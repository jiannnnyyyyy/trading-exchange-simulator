#include "sim/http_server.hpp"

#include <asio/buffer.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/post.hpp>
#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <future>
#include <stdexcept>
#include <string>
#include <system_error>

#ifdef _WIN32
#include <winsock2.h>
#endif

namespace sim::http {
namespace {

using asio::ip::tcp;

/// 排查接入层时打开：cmake -DCMAKE_CXX_FLAGS=-DSIM_HTTP_TRACE
/// 正常情况下编译成空语句，不产生任何开销。
#ifdef SIM_HTTP_TRACE
void trace(const char* format, ...) {
    va_list arguments;
    va_start(arguments, format);
    std::fputs("[http] ", stderr);
    std::vfprintf(stderr, format, arguments);
    std::fputc('\n', stderr);
    va_end(arguments);
}
#else
inline void trace(const char*, ...) {}
#endif

/// 单次读系统调用的上限。请求头和 JSON 下单体都在 1KB 上下，4KB 足以吃满
/// 一个 MTU 的流水线；这个缓冲是**每连接**一份，所以别调大——连接数才是它的乘数。
constexpr std::size_t kReadChunk = 4096;
constexpr std::string_view kHeaderTerminator = "\r\n\r\n";

bool iequals(std::string_view left, std::string_view right) noexcept {
    if (left.size() != right.size()) return false;
    for (std::size_t index = 0; index < left.size(); ++index) {
        const auto a = static_cast<unsigned char>(left[index]);
        const auto b = static_cast<unsigned char>(right[index]);
        if (std::tolower(a) != std::tolower(b)) return false;
    }
    return true;
}

std::string to_lower(std::string_view value) {
    std::string lowered;
    lowered.reserve(value.size());
    for (const unsigned char character : value)
        lowered.push_back(static_cast<char>(std::tolower(character)));
    return lowered;
}

std::string_view trim(std::string_view value) noexcept {
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) value.remove_prefix(1);
    while (!value.empty() && (value.back() == ' ' || value.back() == '\t')) value.remove_suffix(1);
    return value;
}

const char* reason_phrase(int status) noexcept {
    switch (status) {
    case 100: return "Continue";
    case 200: return "OK";
    case 400: return "Bad Request";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 409: return "Conflict";
    case 411: return "Length Required";
    case 413: return "Payload Too Large";
    case 415: return "Unsupported Media Type";
    case 422: return "Unprocessable Entity";
    case 431: return "Request Header Fields Too Large";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 503: return "Service Unavailable";
    case 504: return "Gateway Timeout";
    default: return "Unknown";
    }
}

/// 一次写成一整块（头 + 体），避免小包分多次系统调用
std::string serialize_response(int status, bool http_1_1, bool keep_alive, const Response& response,
                              bool head_only) {
    std::string out;
    out.reserve(response.body.size() + 256);
    out += http_1_1 ? "HTTP/1.1 " : "HTTP/1.0 ";
    out += std::to_string(status);
    out += ' ';
    out += reason_phrase(status);
    out += "\r\nServer: exchange-simulator\r\n";
    if (!response.content_type.empty()) {
        out += "Content-Type: ";
        out += response.content_type;
        out += "\r\n";
    }
    out += "Content-Length: ";
    out += std::to_string(response.body.size());
    out += "\r\n";
    for (const auto& [name, value] : response.headers) {
        out += name;
        out += ": ";
        out += value;
        out += "\r\n";
    }
    out += keep_alive ? "Connection: keep-alive\r\n" : "Connection: close\r\n";
    out += "\r\n";
    // HEAD 只回头，但 Content-Length 仍按 GET 的长度给
    if (!head_only) out += response.body;
    return out;
}

bool wants_keep_alive(const Request& request) {
    const auto connection = to_lower(trim(request.header("connection")));
    if (request.http_1_1) return connection.find("close") == std::string::npos;
    return connection.find("keep-alive") != std::string::npos;
}

/// 解析请求行 + 头。head 不含末尾的空行分隔符。
bool parse_head(std::string_view head, Request& request) {
    while (head.starts_with("\r\n")) head.remove_prefix(2); // 容忍请求前导空行
    const auto line_end = head.find("\r\n");
    const auto request_line = head.substr(0, line_end == std::string_view::npos ? head.size() : line_end);
    const auto first_space = request_line.find(' ');
    const auto last_space = request_line.rfind(' ');
    if (first_space == std::string_view::npos || last_space == first_space)
        return false;
    request.method = std::string(request_line.substr(0, first_space));
    request.target = std::string(request_line.substr(first_space + 1, last_space - first_space - 1));
    const auto version = request_line.substr(last_space + 1);
    if (!version.starts_with("HTTP/1.")) return false;
    request.http_1_1 = version == "HTTP/1.1";
    if (request.method.empty() || request.target.empty()) return false;

    std::size_t position = line_end == std::string_view::npos ? head.size() : line_end + 2;
    while (position < head.size()) {
        const auto next = head.find("\r\n", position);
        const auto stop = next == std::string_view::npos ? head.size() : next;
        const auto line = head.substr(position, stop - position);
        position = stop == head.size() ? head.size() + 2 : stop + 2;
        if (line.empty()) break;
        const auto colon = line.find(':');
        if (colon == std::string_view::npos || colon == 0) return false;
        const auto name = trim(line.substr(0, colon));
        if (name.empty()) return false;
        request.headers.emplace_back(to_lower(name), std::string(trim(line.substr(colon + 1))));
    }
    return true;
}

// ─────────────────────────────────────────────────────────────────────
//  会话：一条连接一个协程
// ─────────────────────────────────────────────────────────────────────

enum class ReadStatus { ok, closed, rejected };

class Session : public std::enable_shared_from_this<Session> {
public:
    Session(tcp::socket socket, std::shared_ptr<const Handler> handler, ServerSettings settings)
        : socket_(std::move(socket)), watchdog_(socket_.get_executor()), handler_(std::move(handler)),
          settings_(settings) {}

    /// 只关 socket：挂起的异步操作会以 operation_aborted / eof 返回，
    /// 协程自己退出，不需要跨线程等待。可在 io 线程上随时调用。
    void abort() {
        std::error_code ignored;
        watchdog_.cancel(ignored);
        socket_.shutdown(tcp::socket::shutdown_both, ignored);
        socket_.close(ignored);
    }

    asio::awaitable<void> run() {
        trace("session start");
        std::size_t served = 0;
        while (true) {
            arm_watchdog();
            Request request;
            Response rejection;
            const auto status = co_await read_request(request, rejection);
            trace("session read status=%d", static_cast<int>(status));
            if (status == ReadStatus::closed) break;
            if (status == ReadStatus::rejected) {
                co_await write_response(nullptr, rejection, false);
                break;
            }

            Response response;
            try {
                response = co_await (*handler_)(request);
            } catch (...) {
                // handler 的异常不能带走整条连接之外的东西：就地转成 500
                response = Response{500, "{\"error\":\"internal_error\"}", "application/json", {}};
            }

            ++served;
            const auto keep_alive =
                wants_keep_alive(request) && served < settings_.max_requests_per_connection;
            const auto written = co_await write_response(&request, response, keep_alive);
            trace("wrote response status=%d keep_alive=%d ok=%d", response.status,
                  keep_alive ? 1 : 0, written ? 1 : 0);
            if (!written) break;
            if (!keep_alive) break;
        }
        trace("session end");
        std::error_code ignored;
        socket_.shutdown(tcp::socket::shutdown_both, ignored);
        socket_.close(ignored);
    }

private:
    /// 空闲/慢请求看门狗：每个请求前重置，到点直接断开连接。
    /// 回调只持有 weak_ptr，因此会话销毁后不会留下悬空句柄。
    void arm_watchdog() {
        watchdog_.expires_after(settings_.idle_timeout);
        auto weak = weak_from_this();
        watchdog_.async_wait(
            [weak](const std::error_code& error) {
                if (error) return; // 被重置或被取消
                if (auto session = weak.lock()) session->abort();
            });
    }

    /// 再读一块进 inbound_；返回 false 表示对端已关闭
    asio::awaitable<bool> fill() {
        std::error_code error;
        const auto received = co_await socket_.async_read_some(
            asio::buffer(chunk_), asio::redirect_error(asio::use_awaitable, error));
        if (error) {
            trace("read error: %s", error.message().c_str());
            if (error == asio::error::eof || error == asio::error::connection_reset ||
                error == asio::error::operation_aborted)
                co_return false;
            throw asio::system_error(error);
        }
        if (received == 0) {
            trace("read returned 0 (peer closed)");
            co_return false;
        }
        trace("read %zu bytes", received);
        inbound_.append(chunk_.data(), received);
        co_return true;
    }

    asio::awaitable<bool> write_raw(const std::string& payload) {
        std::error_code error;
        co_await asio::async_write(socket_, asio::buffer(payload),
                                   asio::redirect_error(asio::use_awaitable, error));
        co_return !error;
    }

    asio::awaitable<bool> write_response(const Request* request, const Response& response,
                                        bool keep_alive) {
        const auto head_only = request != nullptr && request->method == "HEAD";
        const auto http_1_1 = request == nullptr || request->http_1_1;
        co_return co_await write_raw(
            serialize_response(response.status, http_1_1, keep_alive, response, head_only));
    }

    /// 读一个完整请求：先读到请求头结束，再按 Content-Length 读到请求体。
    /// 多读到的字节留在 inbound_ 里，天然支持流水线（下一个请求已在缓冲中）。
    asio::awaitable<ReadStatus> read_request(Request& request, Response& rejection) {
        std::size_t scanned = 0;
        std::size_t head_size = 0;
        while (true) {
            const auto found = inbound_.find(kHeaderTerminator, scanned);
            if (found != std::string::npos) {
                head_size = found;
                break;
            }
            if (inbound_.size() > settings_.max_header_bytes) {
                rejection = Response{431, "{\"error\":\"request_header_too_large\"}",
                                     "application/json", {}};
                co_return ReadStatus::rejected;
            }
            // 分隔符可能被拆在两次读之间，回退 3 字节重新找
            scanned = inbound_.size() >= kHeaderTerminator.size() - 1
                          ? inbound_.size() - (kHeaderTerminator.size() - 1)
                          : 0;
            if (!co_await fill()) co_return ReadStatus::closed;
        }

        const auto head = std::string_view(inbound_).substr(0, head_size);
        const auto parsed = parse_head(head, request);
        inbound_.erase(0, head_size + kHeaderTerminator.size());
        if (!parsed) {
            rejection = Response{400, "{\"error\":\"bad_request\"}", "application/json", {}};
            co_return ReadStatus::rejected;
        }

        // 分块传输：chunked 是唯一支持的 Transfer-Encoding（与旧 httplib 行为一致）
        const auto encoding = to_lower(trim(request.header("transfer-encoding")));
        if (!encoding.empty() && encoding != "identity") {
            if (encoding != "chunked") {
                rejection = Response{501, "{\"error\":\"transfer_encoding_unsupported\"}",
                                     "application/json", {}};
                co_return ReadStatus::rejected;
            }
            if (request.http_1_1 && wants_continue(request)) {
                if (!co_await write_raw("HTTP/1.1 100 Continue\r\n\r\n"))
                    co_return ReadStatus::closed;
            }
            co_return co_await read_chunked_body(request, rejection);
        }

        std::size_t content_length = 0;
        if (const auto declared = request.header("content-length"); !declared.empty()) {
            const auto parse = std::from_chars(declared.data(), declared.data() + declared.size(),
                                               content_length);
            if (parse.ec != std::errc{} || parse.ptr != declared.data() + declared.size()) {
                rejection = Response{400, "{\"error\":\"bad_request\"}", "application/json", {}};
                co_return ReadStatus::rejected;
            }
        }
        if (content_length > settings_.max_body_bytes) {
            rejection = Response{413, "{\"error\":\"payload_too_large\"}", "application/json", {}};
            co_return ReadStatus::rejected;
        }
        // 只有 http.client/curl 这类客户端会带 Expect：按 RFC 先回 100，再收体
        if (content_length > 0 && request.http_1_1 && wants_continue(request)) {
            if (!co_await write_raw("HTTP/1.1 100 Continue\r\n\r\n")) co_return ReadStatus::closed;
        }
        while (inbound_.size() < content_length) {
            if (!co_await fill()) co_return ReadStatus::closed;
        }
        request.body.assign(inbound_.data(), content_length);
        inbound_.erase(0, content_length);
        co_return ReadStatus::ok;
    }

    static bool wants_continue(const Request& request) {
        return to_lower(request.header("expect")).find("100-continue") != std::string::npos;
    }

    /// 从 inbound_ 里切出以 "\r\n" 结尾的一行（不含 CRLF）。缓冲区里没有完整行时继续读。
    asio::awaitable<bool> take_line(std::string& line) {
        std::size_t end = 0;
        while ((end = inbound_.find("\r\n")) == std::string::npos) {
            if (inbound_.size() > settings_.max_header_bytes) co_return false;
            if (!co_await fill()) co_return false;
        }
        line.assign(inbound_.data(), end);
        inbound_.erase(0, end + 2);
        co_return true;
    }

    /// 分块解码：`<hex>[;扩展]\r\n<数据>\r\n` 反复，0 号块后跟（可选的）尾部字段
    asio::awaitable<ReadStatus> read_chunked_body(Request& request, Response& rejection) {
        std::string body;
        while (true) {
            std::string line;
            if (!co_await take_line(line)) co_return ReadStatus::closed;
            const auto semicolon = line.find(';');
            const auto size_text = trim(std::string_view(line).substr(0, semicolon));
            std::size_t chunk_size = 0;
            const auto parse =
                std::from_chars(size_text.data(), size_text.data() + size_text.size(), chunk_size, 16);
            if (size_text.empty() || parse.ec != std::errc{} ||
                parse.ptr != size_text.data() + size_text.size()) {
                rejection = Response{400, "{\"error\":\"bad_request\"}", "application/json", {}};
                co_return ReadStatus::rejected;
            }
            if (chunk_size == 0) break; // 进入尾部字段（通常是空行）
            if (body.size() + chunk_size > settings_.max_body_bytes) {
                rejection = Response{413, "{\"error\":\"payload_too_large\"}", "application/json", {}};
                co_return ReadStatus::rejected;
            }
            while (inbound_.size() < chunk_size + 2) {
                if (!co_await fill()) co_return ReadStatus::closed;
            }
            body.append(inbound_.data(), chunk_size);
            if (std::string_view(inbound_).substr(chunk_size, 2) != "\r\n") {
                rejection = Response{400, "{\"error\":\"bad_request\"}", "application/json", {}};
                co_return ReadStatus::rejected;
            }
            inbound_.erase(0, chunk_size + 2);
        }
        // 尾部字段：读到空行为止（本项目不消费任何 trailer）
        while (true) {
            std::string trailer;
            if (!co_await take_line(trailer)) co_return ReadStatus::closed;
            if (trailer.empty()) break;
        }
        request.body = std::move(body);
        co_return ReadStatus::ok;
    }

    tcp::socket socket_;
    asio::steady_timer watchdog_;
    std::shared_ptr<const Handler> handler_;
    ServerSettings settings_;
    std::array<char, kReadChunk> chunk_{};
    /// 跨读累积的待解析字节（半包 + 流水线的下一个请求）
    std::string inbound_;
};

} // namespace

std::string_view Request::header(std::string_view name) const noexcept {
    for (const auto& [key, value] : headers) {
        if (iequals(key, name)) return value;
    }
    return {};
}

bool Request::has_header(std::string_view name) const noexcept {
    return !header(name).empty();
}

// ─────────────────────────────────────────────────────────────────────
//  服务器
// ─────────────────────────────────────────────────────────────────────

class Server::Impl {
public:
    Impl(asio::io_context& io, Handler handler, ServerSettings settings)
        : io_(io), acceptor_(io), handler_(std::make_shared<const Handler>(std::move(handler))),
          settings_(settings) {}

    std::uint16_t listen(const std::string& address, std::uint16_t port) {
        const auto endpoint = tcp::endpoint(asio::ip::make_address(address), port);
        std::error_code error;
        acceptor_.open(endpoint.protocol(), error);
        if (error) throw std::runtime_error("打开 HTTP 监听端口失败: " + error.message());
#ifdef _WIN32
        // Windows 上 SO_REUSEADDR 的语义和 Linux 不同：它允许第二个进程绑同一端口
        // （第二个会静默接下流量）。服务器要的是"端口被占就报错"，所以用
        // SO_EXCLUSIVEADDRUSE。它必须在 bind 之前设置。
        {
            BOOL exclusive = TRUE;
            ::setsockopt(acceptor_.native_handle(), SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
                         reinterpret_cast<const char*>(&exclusive), sizeof(exclusive));
        }
#else
        acceptor_.set_option(tcp::acceptor::reuse_address(true), error);
        if (error) throw std::runtime_error("设置 HTTP 端口复用失败: " + error.message());
#endif
        acceptor_.bind(endpoint, error);
        if (error) throw std::runtime_error("绑定 HTTP 端口失败: " + error.message());
        acceptor_.listen(asio::socket_base::max_listen_connections, error);
        if (error) throw std::runtime_error("监听 HTTP 端口失败: " + error.message());
        port_ = acceptor_.local_endpoint().port();
        asio::co_spawn(acceptor_.get_executor(), accept_loop(), asio::detached);
        return port_;
    }

    /// 关停必须在 io 线程里做（socket 不是线程安全的）；调用方最多等 2 秒，
    /// 超时也只会更早进入 io_context::stop()，不会卡死进程。
    void stop() {
        if (io_.stopped()) return;
        auto done = std::make_shared<std::promise<void>>();
        auto completed = done->get_future();
        asio::post(io_, [this, done] {
            shutdown_sessions();
            done->set_value();
        });
        completed.wait_for(std::chrono::seconds(2));
    }

    std::uint16_t port() const noexcept {
        return port_;
    }

private:
    asio::awaitable<void> accept_loop() {
        trace("accept loop started, open=%d", acceptor_.is_open() ? 1 : 0);
        while (acceptor_.is_open()) {
            // 每条连接一个 strand：io 线程数 > 1 时也不会让同一个会话的处理交错执行
            auto strand = asio::make_strand(io_);
            tcp::socket socket{strand};
            try {
                co_await acceptor_.async_accept(socket, asio::use_awaitable);
            } catch (const asio::system_error& failure) {
                trace("accept error: %s", failure.what());
                if (!acceptor_.is_open() || failure.code() == asio::error::operation_aborted) break;
                continue; // 例如瞬时资源不足：放过这一轮，别把 accept 循环打死
            } catch (...) {
                trace("accept unknown error");
                break;
            }
            trace("accepted");
            if (!acceptor_.is_open()) break;
            std::error_code ignored;
            socket.set_option(tcp::no_delay(true), ignored); // 关掉 Nagle：请求/应答都是小包
            auto session = std::make_shared<Session>(std::move(socket), handler_, settings_);
            register_session(session);
            // 完成回调里持有 shared_ptr：会话活到协程结束（含全部挂起点）为止。
            // 协程里抛出的异常必须在这里落地，否则 detached 会把它吞掉，连接静默断开。
            asio::co_spawn(strand, session->run(), [session](std::exception_ptr failure) {
                if (!failure) return;
                try {
                    std::rethrow_exception(failure);
                } catch (const std::exception& error) {
                    trace("session ended with: %s", error.what());
                } catch (...) {
                    trace("session ended with unknown exception");
                }
            });
        }
    }

    void register_session(const std::shared_ptr<Session>& session) {
        sessions_.erase(std::remove_if(sessions_.begin(), sessions_.end(),
                                      [](const std::weak_ptr<Session>& weak) { return weak.expired(); }),
                       sessions_.end());
        sessions_.push_back(session);
    }

    void shutdown_sessions() {
        std::error_code ignored;
        acceptor_.close(ignored);
        for (const auto& weak : sessions_) {
            if (auto session = weak.lock()) session->abort();
        }
        sessions_.clear();
    }

    asio::io_context& io_;
    tcp::acceptor acceptor_;
    /// 会话跑起来后仍要能拿到 handler，因此用 shared_ptr 而不是引用
    std::shared_ptr<const Handler> handler_;
    ServerSettings settings_;
    std::vector<std::weak_ptr<Session>> sessions_;
    std::uint16_t port_{0};
};

Server::Server(asio::io_context& io, Handler handler, ServerSettings settings)
    : impl_(std::make_unique<Impl>(io, std::move(handler), settings)) {}

Server::~Server() = default;

std::uint16_t Server::listen(const std::string& address, std::uint16_t port) {
    return impl_->listen(address, port);
}

void Server::stop() {
    impl_->stop();
}

std::uint16_t Server::port() const noexcept {
    return impl_->port();
}

} // namespace sim::http
