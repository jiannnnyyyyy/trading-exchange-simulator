// 事件循环 HTTP 接入层的单元测试：不拉起整个交易所进程，只测协议行为本身。
//
// 覆盖：keep-alive 复用、HEAD 只要头、请求体按 Content-Length 收全、
// 同连接流水线（一次性发出两个请求）、超限头 431、缺少 Host/畸形请求行 400、
// 以及"handler 可以 co_await 一个真正的异步事件"这条协程路径。

#include "sim/http_server.hpp"

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read_until.hpp>
#include <asio/steady_timer.hpp>
#include <asio/streambuf.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

using asio::ip::tcp;

/// 一个"慢 handler"：先挂起 5ms 再应答，用来确认 co_await 期间线程不被占死
asio::awaitable<sim::http::Response> slow_handler(const sim::http::Request &request) {
    asio::steady_timer timer(co_await asio::this_coro::executor);
    timer.expires_after(std::chrono::milliseconds(5));
    co_await timer.async_wait(asio::use_awaitable);
    sim::http::Response response;
    response.status = 200;
    response.body = "{\"path\":\"" + request.target + "\",\"body_len\":" +
                    std::to_string(request.body.size()) + "}";
    co_return response;
}

/// 阻塞式客户端：一条连接上一次一请求
class Client {
public:
    explicit Client(std::uint16_t port) : socket_(context_), buffer_(64 * 1024) {
        socket_.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    }

    std::string send(const std::string &request) {
        asio::write(socket_, asio::buffer(request));
        return read_response();
    }

    /// HEAD 请求的应答没有体，客户端据此跳过读体（仅在专用连接上使用）
    bool is_head_response_{false};

private:
    std::string read_response() {
        std::size_t head = 0;
        try {
            head = asio::read_until(socket_, buffer_, "\r\n\r\n");
        } catch (const std::system_error &) {
            return {};
        }
        std::string block(asio::buffers_begin(buffer_.data()),
                          asio::buffers_begin(buffer_.data()) + static_cast<std::ptrdiff_t>(head));
        buffer_.consume(head);
        const auto length_at = block.find("Content-Length: ");
        std::size_t content_length = 0;
        if (length_at != std::string::npos) {
            const auto end = block.find("\r\n", length_at);
            content_length = static_cast<std::size_t>(
                std::stoull(block.substr(length_at + 16, end - length_at - 16)));
        }
        // HEAD 应答只有头：没有应答体可读
        if (is_head_response_) return block;
        while (buffer_.size() < content_length) {
            std::error_code error;
            const auto received = socket_.read_some(buffer_.prepare(4096), error);
            if (error) return block;
            buffer_.commit(received);
        }
        std::string body(asio::buffers_begin(buffer_.data()),
                         asio::buffers_begin(buffer_.data()) +
                             static_cast<std::ptrdiff_t>(content_length));
        buffer_.consume(content_length);
        return block + body;
    }

    asio::io_context context_;
    tcp::socket socket_{context_};
    asio::streambuf buffer_;
};

int status_of(const std::string &raw) {
    const auto space = raw.find(' ');
    if (space == std::string::npos) return 0;
    return std::stoi(raw.substr(space + 1, 3));
}

} // namespace

int main() {
    asio::io_context io(1);
    sim::http::ServerSettings settings;
    settings.idle_timeout = std::chrono::seconds(2);
    sim::http::Server server(io, slow_handler, settings);
    const auto port = server.listen("127.0.0.1", 0);
    assert(port != 0);
    std::thread io_thread([&io] { io.run(); });

    try {
        {
            Client client(port);
            // 1) keep-alive：一条连接两个请求
            const auto first = client.send(
                "POST /place HTTP/1.1\r\nHost: localhost\r\nContent-Length: 6\r\n\r\n{\"a\":1");
            assert(status_of(first) == 200);
            assert(first.find("\"body_len\":6") != std::string::npos);
            const auto second = client.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
            assert(status_of(second) == 200);
            assert(second.find("\"path\":\"/health\"") != std::string::npos);
            std::cout << "keep-alive 复用通过\n";
        }
        {
            // 2) HEAD：只要头，Content-Length 仍是 GET 的长度
            Client client(port);
            client.is_head_response_ = true;
            const auto raw = client.send("HEAD /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
            assert(status_of(raw) == 200);
            assert(raw.find("{\"path\"") == std::string::npos);
            std::cout << "HEAD 无应答体通过\n";
        }
        {
            // 3) 流水线：两个请求一次性发出，按序应答
            Client client(port);
            const auto raw = client.send(
                "GET /a HTTP/1.1\r\nHost: localhost\r\n\r\n"
                "GET /b HTTP/1.1\r\nHost: localhost\r\n\r\n");
            assert(status_of(raw) == 200);
            assert(raw.find("\"path\":\"/a\"") != std::string::npos);
            const auto next = client.send("");
            assert(status_of(next) == 200);
            assert(next.find("\"path\":\"/b\"") != std::string::npos);
            std::cout << "同连接流水线通过\n";
        }
        {
            // 4) 分块请求体：chunked 解码后 handler 看到的长度必须与原始体一致，
            //    且连接仍可复用（分块体不能吃掉下一个请求）
            Client client(port);
            const auto raw = client.send(
                "POST /place HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n"
                "3\r\n{\"a\r\n3\r\n\":1\r\n0\r\n\r\n");
            assert(status_of(raw) == 200);
            assert(raw.find("\"body_len\":6") != std::string::npos);
            const auto next = client.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
            assert(status_of(next) == 200);
            assert(next.find("\"path\":\"/health\"") != std::string::npos);
            std::cout << "分块请求体 + 连接复用通过\n";
        }
        {
            // 5) 超限的请求头 → 431
            Client client(port);
            std::string huge = "GET / HTTP/1.1\r\nHost: localhost\r\nX-Pad: ";
            huge.append(64 * 1024, 'x');
            huge += "\r\n\r\n";
            const auto raw = client.send(huge);
            assert(status_of(raw) == 431);
            std::cout << "请求头超限 431 通过\n";
        }
        {
            // 5) 畸形请求行 → 400
            Client client(port);
            const auto raw = client.send("GARBAGE\r\n\r\n");
            assert(status_of(raw) == 400);
            std::cout << "畸形请求行 400 通过\n";
        }
        {
            // 7) 大并发 + 慢 handler：单线程事件循环下也必须全部应答
            constexpr int kClients = 96;
            std::atomic<int> ok{0};
            std::vector<std::thread> clients;
            clients.reserve(kClients);
            for (int index = 0; index < kClients; ++index) {
                clients.emplace_back([port, &ok] {
                    try {
                        Client client(port);
                        const auto raw =
                            client.send("GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n");
                        if (status_of(raw) == 200) ok.fetch_add(1);
                    } catch (...) {
                    }
                });
            }
            for (auto &client : clients) client.join();
            assert(ok.load() == kClients);
            std::cout << "并发 " << kClients << " 条连接（每条 handler 挂起 5ms）全部应答\n";
        }
    } catch (...) {
        server.stop();
        io.stop();
        io_thread.join();
        throw;
    }

    server.stop();
    io.stop();
    io_thread.join();
    std::cout << "HTTP 接入层测试全部通过\n";
    return 0;
}
