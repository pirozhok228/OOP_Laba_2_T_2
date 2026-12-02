#include <boost/asio.hpp>
#include <boost/asio/spawn.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <exception>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace asio = boost::asio;

enum class LogLevel { Debug = 0, Info = 1, Warn = 2, Error = 3 };

class Logger {
public:
    static Logger& instance() {
        static Logger logger;
        return logger;
    }

    void configure(const std::string& filePath = "log.txt") {
        std::lock_guard<std::mutex> lock(mutex);
        file.open(filePath, std::ios::app);

        if (!file.is_open()) {
            std::cerr << "Не удалось открыть файл логов: "
                      << filePath << '\n';
        }
    }

    bool enabled(LogLevel l) const {
        return l >= level;
    }

    void log(LogLevel l, const std::string& message) {
        std::ostringstream line;
        line << timestamp()
             << " [" << levelName(l) << "]"
             << " [поток " << std::this_thread::get_id() << "] "
             << message;

        std::lock_guard<std::mutex> lock(mutex);

        // Вывод в консоль
        std::cout << line.str() << '\n';
        std::cout.flush();

        // Запись в файл
        if (file.is_open()) {
            file << line.str() << '\n';
            file.flush();
        }
    }

private:
    Logger() = default;

    static const char* levelName(LogLevel l) {
        switch (l) {
            case LogLevel::Debug: return "DEBUG";
            case LogLevel::Info:  return "INFO";
            case LogLevel::Warn:  return "WARN";
            case LogLevel::Error: return "ERROR";
        }
        return "UNKNOWN";
    }

    static std::string timestamp() {
        const auto now = std::chrono::system_clock::now();
        const std::time_t time = std::chrono::system_clock::to_time_t(now);
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count() % 1000;

        std::tm tm{};
#ifdef _WIN32
        localtime_s(&tm, &time);
#else
        localtime_r(&time, &tm);
#endif

        std::ostringstream result;
        result << std::put_time(&tm, "%Y-%m-%d %H:%M:%S")
               << '.' << std::setw(3) << std::setfill('0') << ms;
        return result.str();
    }

    std::mutex mutex;
    std::ofstream file;
    LogLevel level = LogLevel::Debug;
};

inline void appendAll(std::ostringstream&) {}

template <typename T, typename... Rest>
void appendAll(std::ostringstream& os, T&& first, Rest&&... rest) {
    os << std::forward<T>(first);
    appendAll(os, std::forward<Rest>(rest)...);
}

template <typename... Args>
std::string concat(Args&&... args) {
    std::ostringstream os;
    appendAll(os, std::forward<Args>(args)...);
    return os.str();
}

#define LOG(lvl, ...) \
    do { if (Logger::instance().enabled(lvl)) Logger::instance().log(lvl, concat(__VA_ARGS__)); } while (0)
#define LOG_DEBUG(...) LOG(LogLevel::Debug, __VA_ARGS__)
#define LOG_INFO(...)  LOG(LogLevel::Info,  __VA_ARGS__)
#define LOG_WARN(...)  LOG(LogLevel::Warn,  __VA_ARGS__)
#define LOG_ERROR(...) LOG(LogLevel::Error, __VA_ARGS__)

struct Record {
    std::int64_t timestamp = 0;
    std::string message;
    std::size_t fileIndex = 0;
};

bool parseRecord(const std::string& line, std::size_t fileIndex, Record& record) {
    const auto separator = line.find_first_of(" \t");
    if (separator == std::string::npos) return false;

    try {
        std::size_t used = 0;
        const std::string timeText = line.substr(0, separator);
        record.timestamp = std::stoll(timeText, &used);
        if (used != timeText.size()) return false;
    } catch (...) {
        return false;
    }

    std::size_t messageStart = line.find_first_not_of(" \t", separator);
    record.message = messageStart == std::string::npos ? "" : line.substr(messageStart);
    record.fileIndex = fileIndex;
    return true;
}

[[noreturn]] void throwBadRecord(std::size_t fileIndex, std::size_t lineNo, const std::string& line) {
    LOG_ERROR("Некорректная запись: файл #", fileIndex, ", строка ", lineNo,
              ": \"", line.substr(0, 80), "\"");
    throw std::runtime_error("Некорректная запись в файле с индексом " + std::to_string(fileIndex));
}

class SyncLineReader {
public:
    explicit SyncLineReader(const std::string& path) : input(path), path(path) {
        if (!input) {
            LOG_ERROR("Не удалось открыть файл: ", path);
            throw std::runtime_error("Не удалось открыть файл: " + path);
        }
        LOG_INFO("Открыт входной файл: ", path);
    }

    bool next(Record& record, std::size_t fileIndex) {
        std::string line;
        if (!std::getline(input, line)) {
            LOG_DEBUG("Файл #", fileIndex, " (", path, ") прочитан до конца, строк: ", lineNo);
            return false;
        }
        ++lineNo;
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (!parseRecord(line, fileIndex, record)) throwBadRecord(fileIndex, lineNo, line);
        LOG_DEBUG("Файл #", fileIndex, ": прочитана строка ", lineNo, ", timestamp=", record.timestamp);
        return true;
    }

private:
    std::ifstream input;
    std::string path;
    std::size_t lineNo = 0;
};

class AsyncLineReader {
public:
    AsyncLineReader(const std::string& path, std::size_t blockSize,
                    asio::io_context& io, asio::thread_pool& pool)
        : input(path, std::ios::binary), path(path), blockSize(blockSize), io(io), pool(pool) {
        if (!input) {
            LOG_ERROR("Не удалось открыть файл: ", path);
            throw std::runtime_error("Не удалось открыть файл: " + path);
        }
        if (blockSize == 0) throw std::runtime_error("Размер блока должен быть положительным");
        LOG_INFO("Открыт входной файл: ", path, ", размер блока: ", blockSize);
    }

    bool next(Record& record, std::size_t fileIndex, asio::yield_context yield) {
        for (;;) {
            const auto newline = pending.find('\n');
            if (newline != std::string::npos) {
                std::string line = pending.substr(0, newline);
                pending.erase(0, newline + 1);
                ++lineNo;
                if (!line.empty() && line.back() == '\r') line.pop_back();
                if (!parseRecord(line, fileIndex, record)) throwBadRecord(fileIndex, lineNo, line);
                LOG_DEBUG("Файл #", fileIndex, ": разобрана строка ", lineNo,
                          ", timestamp=", record.timestamp);
                return true;
            }

            if (eof) {
                if (pending.empty()) {
                    LOG_DEBUG("Файл #", fileIndex, " (", path, ") прочитан до конца: блоков ",
                              blocksRead, ", байт ", bytesRead);
                    return false;
                }
                std::string line = std::move(pending);
                pending.clear();
                ++lineNo;
                if (!line.empty() && line.back() == '\r') line.pop_back();
                if (!parseRecord(line, fileIndex, record)) throwBadRecord(fileIndex, lineNo, line);
                LOG_DEBUG("Файл #", fileIndex, ": разобрана последняя строка ", lineNo,
                          " (без \\n), timestamp=", record.timestamp);
                return true;
            }

            readBlockInPool(fileIndex, yield);
            if (failed) {
                LOG_ERROR("Ошибка чтения файла #", fileIndex, " (", path, ")");
                throw std::runtime_error("Ошибка чтения входного файла");
            }
        }
    }

private:
    void readBlockInPool(std::size_t fileIndex, asio::yield_context yield) {
        LOG_DEBUG("Файл #", fileIndex, ": запрос на чтение блока, задача уходит в пул потоков");
        asio::steady_timer signal(io);
        signal.expires_at(std::chrono::steady_clock::time_point::max());

        asio::post(pool, [this, fileIndex, &signal]() {
            std::string block(blockSize, '\0');
            input.read(&block[0], static_cast<std::streamsize>(block.size()));
            const std::streamsize count = input.gcount();
            if (count > 0) {
                pending.append(block.data(), static_cast<std::size_t>(count));
                ++blocksRead;
                bytesRead += static_cast<std::size_t>(count);
                LOG_INFO("Завершено чтение блока файла ", fileIndex, ", байт: ", count);
            }
            if (input.eof()) {
                eof = true;
                LOG_DEBUG("Файл #", fileIndex, ": достигнут конец файла");
            } else if (!input && count == 0) {
                failed = true;
            }
            asio::post(io, [&signal]() { signal.cancel(); });
        });

        boost::system::error_code ignored;
        signal.async_wait(yield[ignored]);
    }

    std::ifstream input;
    std::string path;
    std::size_t blockSize;
    asio::io_context& io;
    asio::thread_pool& pool;
    std::string pending;
    bool eof = false;
    bool failed = false;
    std::size_t lineNo = 0;
    std::size_t blocksRead = 0;
    std::size_t bytesRead = 0;
};

struct LaterRecord {
    bool operator()(const Record& a, const Record& b) const {
        if (a.timestamp != b.timestamp) return a.timestamp > b.timestamp;
        return a.fileIndex > b.fileIndex;
    }
};

void mergeSync(const std::vector<std::string>& paths, const std::string& outputPath) {
    LOG_INFO("Синхронное слияние: файлов ", paths.size(), ", результат: ", outputPath);

    std::vector<std::unique_ptr<SyncLineReader>> readers;
    std::priority_queue<Record, std::vector<Record>, LaterRecord> queue;

    for (std::size_t i = 0; i < paths.size(); ++i) {
        readers.push_back(std::make_unique<SyncLineReader>(paths[i]));
        Record record;
        if (readers.back()->next(record, i)) queue.push(std::move(record));
        else LOG_WARN("Входной файл пуст: ", paths[i]);
    }

    std::ofstream output(outputPath);
    if (!output) {
        LOG_ERROR("Не удалось создать выходной файл: ", outputPath);
        throw std::runtime_error("Не удалось создать выходной файл");
    }

    std::size_t written = 0;
    while (!queue.empty()) {
        Record current = queue.top();
        queue.pop();
        output << current.timestamp << '\t' << current.message << '\n';
        ++written;
        LOG_DEBUG("Записана запись #", written, " из файла #", current.fileIndex,
                  ", timestamp=", current.timestamp);

        Record next;
        if (readers[current.fileIndex]->next(next, current.fileIndex))
            queue.push(std::move(next));
    }
    if (!output) {
        LOG_ERROR("Ошибка записи итогового журнала: ", outputPath);
        throw std::runtime_error("Ошибка записи итогового журнала");
    }
    LOG_INFO("Синхронное слияние завершено, записано записей: ", written);
}

struct InitialState {
    InitialState(asio::io_context& context, std::size_t count)
        : timer(context), remaining(count), records(count), has(count, false), errors(count) {}
    asio::steady_timer timer;
    std::size_t remaining;
    std::vector<Record> records;
    std::vector<bool> has;
    std::vector<std::exception_ptr> errors;
};

void mergeAsync(asio::io_context& io, asio::thread_pool& pool,
                const std::vector<std::string>& paths,
                const std::string& outputPath, std::size_t blockSize,
                asio::yield_context yield) {
    LOG_INFO("Асинхронное слияние: файлов ", paths.size(), ", результат: ", outputPath);

    std::vector<std::unique_ptr<AsyncLineReader>> readers;
    for (const auto& path : paths)
        readers.push_back(std::make_unique<AsyncLineReader>(path, blockSize, io, pool));

    std::ofstream output(outputPath);
    if (!output) {
        LOG_ERROR("Не удалось создать выходной файл: ", outputPath);
        throw std::runtime_error("Не удалось создать выходной файл");
    }

    std::priority_queue<Record, std::vector<Record>, LaterRecord> queue;

    auto state = std::make_shared<InitialState>(io, readers.size());
    if (!readers.empty()) {
        LOG_INFO("Параллельное чтение первых записей из ", readers.size(), " файлов");
        state->timer.expires_at(std::chrono::steady_clock::time_point::max());
        for (std::size_t i = 0; i < readers.size(); ++i) {
            AsyncLineReader* reader = readers[i].get();
            asio::spawn(io, [state, reader, i](asio::yield_context childYield) {
                try {
                    state->has[i] = reader->next(state->records[i], i, childYield);
                    if (!state->has[i]) LOG_WARN("Входной файл #", i, " пуст");
                } catch (...) {
                    state->errors[i] = std::current_exception();
                    LOG_ERROR("Ошибка при чтении первой записи файла #", i);
                }
                if (--state->remaining == 0) state->timer.cancel();
            });
        }
        boost::system::error_code ignored;
        state->timer.async_wait(yield[ignored]);
        LOG_INFO("Первые записи всех файлов получены, начинается слияние");
        for (std::size_t i = 0; i < readers.size(); ++i) {
            if (state->errors[i]) std::rethrow_exception(state->errors[i]);
            if (state->has[i]) queue.push(std::move(state->records[i]));
        }
    }

    std::size_t written = 0;
    while (!queue.empty()) {
        Record current = queue.top();
        queue.pop();
        output << current.timestamp << '\t' << current.message << '\n';
        if (!output) {
            LOG_ERROR("Ошибка записи итогового журнала: ", outputPath);
            throw std::runtime_error("Ошибка записи итогового журнала");
        }
        ++written;
        LOG_DEBUG("Записана запись #", written, " из файла #", current.fileIndex,
                  ", timestamp=", current.timestamp);

        Record next;
        if (readers[current.fileIndex]->next(next, current.fileIndex, yield))
            queue.push(std::move(next));
    }
    LOG_INFO("Асинхронное слияние завершено, записано записей: ", written);
}

int main(int argc, char* argv[]) {
    Logger::instance().configure("../../log.txt");

    try {
        if (argc < 5) {
            std::cout << "Использование:\n"
                      << "  log_merger sync <output.txt> <block_size> <input1> [input2 ...]\n"
                      << "  log_merger async <output.txt> <block_size> <input1> [input2 ...]\n";
            return 1;
        }

        const std::string mode = argv[1];
        const std::string outputPath = argv[2];
        const std::size_t blockSize = static_cast<std::size_t>(std::stoull(argv[3]));
        if (blockSize == 0) throw std::runtime_error("Размер блока должен быть положительным");

        std::vector<std::string> paths;
        for (int i = 4; i < argc; ++i) paths.emplace_back(argv[i]);
        if (paths.empty()) throw std::runtime_error("Не указаны входные файлы");

        LOG_INFO("Запуск: режим=", mode, ", выходной файл=", outputPath,
                 ", блок=", blockSize, " байт, входных файлов=", paths.size());

        const auto wallStart = std::chrono::system_clock::now();
        const auto start = std::chrono::steady_clock::now();
        if (mode == "sync") {
            mergeSync(paths, outputPath);
        } else if (mode == "async") {
            asio::io_context io;
            const unsigned threads = std::max(2u, std::thread::hardware_concurrency());
            LOG_INFO("Создан пул потоков, размер: ", threads);
            asio::thread_pool pool(threads);
            std::exception_ptr asyncError;
            asio::spawn(io, [&](asio::yield_context yield) {
                try {
                    mergeAsync(io, pool, paths, outputPath, blockSize, yield);
                } catch (...) {
                    asyncError = std::current_exception();
                }
            });
            io.run();
            pool.join();
            LOG_DEBUG("io_context завершил работу, пул потоков остановлен");
            if (asyncError) std::rethrow_exception(asyncError);
        } else {
            LOG_ERROR("Неизвестный режим: ", mode);
            throw std::runtime_error("Режим должен быть sync или async");
        }

        const auto finish = std::chrono::steady_clock::now();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(finish - start).count();
        LOG_INFO("Работа завершена успешно за ", elapsed, " мс");

        std::cout << "Start: " << std::chrono::system_clock::to_time_t(wallStart) << "\n";
        std::cout << "End: " << std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()) << "\n";
        std::cout << "Mode: " << mode << "\n";
        std::cout << "Count input files: " << paths.size() << "\n";
        std::cout << "Size of block: " << blockSize << " bytes\n";
        std::cout << "Result file: " << outputPath << "\n";
        std::cout << "Time: " << elapsed << " мс\n";
    } catch (const std::exception& e) {
        LOG_ERROR("Аварийное завершение: ", e.what());
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
    return 0;
}