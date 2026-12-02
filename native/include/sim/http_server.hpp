#pragma once

// 单线程事件循环式 HTTP/1.1 接入层。
//
// 与"一请求一线程"的阻塞服务器（如 cpp-httplib 的线程池）不同，这里一条 io 线程
// 通过 IOCP/epoll 复用**全部**连接：连接的读写都是异步操作，handler 是协程，
// 遇到需要等待的外部事件（例如撮合结果）就 co_await 挂起，把线程让给别的连接。
//
// 因此：
//   线程数 = 1（可配 2），与连接数完全无关；
//   handler 里绝不允许阻塞——一旦阻塞，整条 io 线程上所有连接都会停摆。
//
// 结构参考 CppServer 的 HTTPServer/HTTPSession：accept 循环 + 每连接一个会话状态机，
// 但把状态机改写成协程，省掉回调嵌套，也让"等撮合结果"能写成顺序代码。

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sim::http {

/// 一条请求的解析结果。方法/路径/头都按原样保留，头名已转小写。
struct Request {
    std::string method;
    std::string target;
    bool http_1_1{true};
    std::vector<std::pair<std::string, std::string>> headers;
    std::string body;

    /// 头名大小写不敏感；没有该头时返回空视图
    std::string_view header(std::string_view name) const noexcept;
    bool has_header(std::string_view name) const noexcept;
};

/// 应答。默认按 application/json 输出，与既有 HTTP 契约一致。
struct Response {
    int status{200};
    std::string body;
    std::string content_type{"application/json"};
    std::vector<std::pair<std::string, std::string>> headers;
};

/// 请求处理协程。**必须**把阻塞操作换成 co_await，否则会卡住整条 io 线程。
using Handler = std::function<asio::awaitable<Response>(const Request&)>;

struct ServerSettings {
    /// 请求行 + 头的字节上限，超限回 431
    std::size_t max_header_bytes{32 * 1024};
    /// 请求体上限，超限回 413
    std::size_t max_body_bytes{2 * 1024 * 1024};
    /// 单连接最多处理多少个请求（对应 httplib 的 keep-alive 上限）
    std::size_t max_requests_per_connection{100};
    /// 空闲/慢请求看门狗：读完一个请求的时限，到点直接断开
    std::chrono::seconds idle_timeout{5};
};

/// 事件循环里的 HTTP 服务器。所有会话协程都跑在构造时给出的 io_context 上。
class Server {
public:
    Server(asio::io_context& io, Handler handler, ServerSettings settings = {});
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    /// 绑定并开始 accept。port 传 0 时由系统分配，返回实际端口。
    /// 必须在 io_context.run() 之前调用（accept 循环按协程投递）。
    std::uint16_t listen(const std::string& address, std::uint16_t port);
    /// 停止 accept 并断开在连会话；在 io 线程上执行，调用方最多阻塞 2 秒等待完成。
    void stop();
    std::uint16_t port() const noexcept;

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace sim::http
