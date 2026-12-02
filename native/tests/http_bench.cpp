// 接入层压测客户端（不进 ctest，手动运行）。
//
// 为什么需要它：scripts/benchmark_http.py 用 Python 的 http.client + 线程池，
// 客户端自己就成了天花板（8 线程时两种 workload 都卡在 3k 请求/秒附近），
// 量不出服务端还剩多少余量。这里用 vendored asio 写一个至少快一个数量级的
// 负载发生器：N 条 keep-alive 连接 × 每条 M 个请求，单线程事件循环驱动，
// 与服务端同构（同样不靠线程数堆吞吐）。
//
// 用法：
//   exchange_simulator_http_bench.exe --port 8080 [--connections 32] [--requests 2000]
//                                     [--workload place|health] [--warmup 100]
// 输出：请求总数 / 用时 / 请求每秒 / p50/p95/p99/max 往返延迟 / 失败数。

#include <asio/awaitable.hpp>
#include <asio/buffer.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/redirect_error.hpp>
#include <asio/strand.hpp>
#include <asio/streambuf.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using asio::ip::tcp;

struct Options {
    std::uint16_t port{8080};
    int connections{32};
    int requests{2000};
    int warmup{100};
    int client_threads{1};
    bool place{true};
};

struct Slot {
    /// 每个连接独占一格统计，避免锁（客户端只跑一条 io 线程）
    std::vector<double> latencies;
    std::uint64_t failures{0};
};

std::string build_place_request(std::uint64_t order_id) {
    const auto body = "{\"order_id\":" + std::to_string(order_id) +
                      ",\"user_id\":10001,\"symbol\":600000,\"price\":100,\"size\":1,"
                      "\"action\":\"1\",\"order_type\":\"IOC\"}";
    return "POST /place HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
           "Content-Length: " +
           std::to_string(body.size()) + "\r\n\r\n" + body;
}

constexpr std::string_view kHealthRequest = "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";

/// 读一个应答：先读头，再按 Content-Length 读体
asio::awaitable<bool> read_response(tcp::socket& socket, asio::streambuf& buffer,
                                    std::error_code& error) {
    buffer.consume(buffer.size());
    std::size_t head = 0;
    head = co_await asio::async_read_until(socket, buffer, "\r\n\r\n",
                                           asio::redirect_error(asio::use_awaitable, error));
    if (error) co_return false;
    const auto begin = asio::buffers_begin(buffer.data());
    const std::string block(begin, begin + static_cast<std::ptrdiff_t>(head));
    const std::string_view view(block);
    const auto length_at = view.find("Content-Length: ");
    std::size_t content_length = 0;
    if (length_at != std::string_view::npos) {
        const auto end = view.find("\r\n", length_at);
        const auto value = view.substr(length_at + 16, end - length_at - 16);
        std::from_chars(value.data(), value.data() + value.size(), content_length);
    }
    buffer.consume(head);
    // 应答体剩下的部分：缓冲区里已有的先吃掉，不够再读
    if (buffer.size() < content_length) {
        const auto missing = content_length - buffer.size();
        co_await asio::async_read(socket, buffer, asio::transfer_exactly(missing),
                                  asio::redirect_error(asio::use_awaitable, error));
        if (error) co_return false;
    }
    buffer.consume(content_length);
    co_return true;
}

/// 连到服务端；成功返回 true
asio::awaitable<bool> connect_to(tcp::socket& socket, std::uint16_t port) {
    std::error_code error;
    co_await socket.async_connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port),
                                  asio::redirect_error(asio::use_awaitable, error));
    if (error) {
        std::cerr << "连接失败: " << error.message() << '\n';
        co_return false;
    }
    socket.set_option(tcp::no_delay(true), error);
    co_return true;
}

asio::awaitable<void> run_connection(const Options& options, int index, Slot& slot) {
    std::error_code error;
    tcp::socket socket(co_await asio::this_coro::executor);
    if (!co_await connect_to(socket, options.port)) {
        slot.failures += static_cast<std::uint64_t>(options.requests);
        co_return;
    }

    asio::streambuf buffer(64 * 1024);
    slot.latencies.reserve(static_cast<std::size_t>(options.requests));
    int warmup_left = options.warmup;
    int completed = 0;
    std::uint64_t attempt = 0;
    while (completed < options.requests) {
        // 服务端会按 keep-alive 上限主动关连接：这里按真实客户端的方式重连，
        // 重连不消耗请求配额，但每次尝试都换一个新的订单号（避免 409）
        const auto order_id = static_cast<std::uint64_t>(index) * 100000000ULL + ++attempt;
        const auto request =
            options.place ? build_place_request(order_id) : std::string(kHealthRequest);
        const auto started = std::chrono::steady_clock::now();
        co_await asio::async_write(socket, asio::buffer(request),
                                   asio::redirect_error(asio::use_awaitable, error));
        if (!error && co_await read_response(socket, buffer, error)) {
            if (warmup_left > 0) {
                --warmup_left;
            } else {
                slot.latencies.push_back(
                    std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() -
                                                             started)
                        .count());
                ++completed;
            }
            continue;
        }
        socket.close(error);
        if (!co_await connect_to(socket, options.port)) {
            slot.failures += static_cast<std::uint64_t>(options.requests - completed);
            co_return;
        }
    }
    socket.shutdown(tcp::socket::shutdown_both, error);
    socket.close(error);
}

double percentile(const std::vector<double>& sorted, double ratio) {
    if (sorted.empty()) return 0.0;
    const auto index = static_cast<std::size_t>(ratio * static_cast<double>(sorted.size() - 1));
    return sorted[std::min(index, sorted.size() - 1)];
}

bool parse_int(const char* text, int& value) {
    const auto parsed = std::from_chars(text, text + std::strlen(text), value);
    return parsed.ec == std::errc{} && *parsed.ptr == '\0';
}

} // namespace

int main(int argc, char** argv) {
    Options options;
    for (int index = 1; index < argc; ++index) {
        const std::string_view argument(argv[index]);
        const char* value = index + 1 < argc ? argv[index + 1] : nullptr;
        if (argument == "--port" && value) {
            int port = 0;
            if (!parse_int(value, port) || port <= 0 || port > 65535) {
                std::cerr << "--port 非法\n";
                return 2;
            }
            options.port = static_cast<std::uint16_t>(port);
            ++index;
        } else if (argument == "--connections" && value) {
            if (!parse_int(value, options.connections) || options.connections <= 0) {
                std::cerr << "--connections 非法\n";
                return 2;
            }
            ++index;
        } else if (argument == "--requests" && value) {
            if (!parse_int(value, options.requests) || options.requests <= 0) {
                std::cerr << "--requests 非法\n";
                return 2;
            }
            ++index;
        } else if (argument == "--warmup" && value) {
            if (!parse_int(value, options.warmup) || options.warmup < 0) {
                std::cerr << "--warmup 非法\n";
                return 2;
            }
            ++index;
        } else if (argument == "--client-threads" && value) {
            if (!parse_int(value, options.client_threads) || options.client_threads <= 0 ||
                options.client_threads > 32) {
                std::cerr << "--client-threads 非法（1~32）\n";
                return 2;
            }
            ++index;
        } else if (argument == "--workload" && value) {
            const std::string_view workload(value);
            if (workload == "health") {
                options.place = false;
            } else if (workload == "place") {
                options.place = true;
            } else {
                std::cerr << "--workload 只能是 place 或 health\n";
                return 2;
            }
            ++index;
        } else {
            std::cerr << "未知参数: " << argument << '\n';
            return 2;
        }
    }

    asio::io_context io(options.client_threads);
    std::vector<Slot> slots(static_cast<std::size_t>(options.connections));
    std::atomic<int> finished{0};
    const auto started = std::chrono::steady_clock::now();
    for (int index = 0; index < options.connections; ++index) {
        // 每条连接一条 strand：客户端多线程时同一个连接的处理不会交错
        asio::co_spawn(asio::make_strand(io),
                       run_connection(options, index, slots[static_cast<std::size_t>(index)]),
                       [&finished](std::exception_ptr failure) {
                           if (failure) ++finished; // 异常也算完成，最后统一统计
                           ++finished;
                       });
    }
    std::vector<std::thread> workers;
    for (int index = 1; index < options.client_threads; ++index)
        workers.emplace_back([&io] { io.run(); });
    io.run();
    for (auto& worker : workers) worker.join();
    const auto elapsed =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();

    std::vector<double> latencies;
    std::uint64_t failures = 0;
    for (const auto& slot : slots) {
        latencies.insert(latencies.end(), slot.latencies.begin(), slot.latencies.end());
        failures += slot.failures;
    }
    std::sort(latencies.begin(), latencies.end());
    const auto total = static_cast<std::uint64_t>(options.connections) *
                       static_cast<std::uint64_t>(options.requests);

    std::cout << std::fixed << std::setprecision(3);
    std::cout << "workload=" << (options.place ? "place" : "health")
              << " connections=" << options.connections << " requests/conn=" << options.requests
              << " warmup=" << options.warmup << " client_threads=" << options.client_threads
              << '\n';
    std::cout << "总请求 " << total << "，用时 " << elapsed << " s，吞吐 "
              << (elapsed > 0 ? static_cast<double>(total) / elapsed : 0.0) << " 请求/秒\n";
    std::cout << "往返延迟(ms): p50=" << percentile(latencies, 0.50)
              << " p95=" << percentile(latencies, 0.95)
              << " p99=" << percentile(latencies, 0.99);
    if (!latencies.empty()) std::cout << " max=" << latencies.back();
    std::cout << "\n失败请求 " << failures << "（完成连接 " << finished.load() << "）\n";
    return failures == 0 ? 0 : 1;
}
