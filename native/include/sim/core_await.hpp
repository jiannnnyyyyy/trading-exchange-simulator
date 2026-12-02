#pragma once

// 撮合结果 → asio 协程的桥。
//
// 阻塞版 submit_order 让调用线程自旋/停靠在结果槽上，线程被这一笔订单独占，
// 因此"一条线程一条连接"必然成立。这里把等待权交给流水线：提交后协程挂起、
// 线程立刻回去服务别的连接，结果就绪时由流水线的结果线程 asio::post 回来恢复。
//
// 于是"连接数"与"线程数"彻底解耦：1 条 io 线程能同时挂起任意多笔在途订单。
//
// 实现要点：asio::awaitable 只能 co_await 它自己的 awaitable，所以这里把
// "流水线异步提交"包装成一个标准的 asio 异步操作（async_initiate），
// 完成签名固定为 void(std::error_code, CoreReply)，并且**永远用成功码完成**：
// 业务异常放在 CoreReply::error 里，由协程自己 rethrow，这样 CoreTimeout 之类
// 的类型不会在 asio 层被折叠成 system_error。
//
// 生命周期约定：io_context 必须比流水线活得久（先 reset 流水线，再析构
// io_context），否则结果线程可能向已析构的 io_context 投递。

#include "sim/pipeline.hpp"

#include <asio/associated_executor.hpp>
#include <asio/async_result.hpp>
#include <asio/awaitable.hpp>
#include <asio/post.hpp>
#include <asio/use_awaitable.hpp>

#include <coroutine>
#include <exception>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <type_traits>
#include <utility>

namespace sim {

namespace detail {

/// 一次提交的"启动器"：只描述提交哪笔命令，不持有任何生命周期
struct CoreSubmit {
    CommandPipeline* pipeline{nullptr};
    OrderCommand command{};
    bool is_cancel{false};

    void operator()(CommandPipeline::AsyncCompletion completion) const {
        if (is_cancel) {
            pipeline->submit_cancel_async(command.uid, command.order_id, command.symbol,
                                          std::move(completion));
        } else {
            pipeline->submit_order_async(command, std::move(completion));
        }
    }
};

/// 把一次异步提交变成 asio 异步操作：提交 → 结果线程回调 → post 回调用方线程
template <typename CompletionToken>
auto async_core_reply(CoreSubmit submit, CompletionToken&& token) {
    return asio::async_initiate<CompletionToken, void(std::error_code, CoreReply)>(
        [submit](auto handler) {
            // use_awaitable 的完成处理器是 move-only，用 shared_ptr 兜住才能塞进
            // std::function；协程被销毁（停机）时它也只是随 io_context 一起释放。
            using handler_type = std::decay_t<decltype(handler)>;
            auto shared_handler = std::make_shared<handler_type>(std::move(handler));
            auto executor = asio::get_associated_executor(*shared_handler);
            submit([shared_handler, executor](CoreReply reply) mutable {
                // 回调在流水线线程上：只做一次投递，HTTP 逻辑一律回到 io 线程
                asio::post(executor, [shared_handler, reply = std::move(reply)]() mutable {
                    (*shared_handler)(std::error_code{}, std::move(reply));
                });
            });
        },
        token);
}

} // namespace detail

/// 提交一笔委托并等到撮合回报（挂起期间不占线程）
inline asio::awaitable<ExecutionReport> await_order(CommandPipeline& pipeline,
                                                    OrderCommand command) {
    auto reply = co_await detail::async_core_reply(
        detail::CoreSubmit{&pipeline, command, false}, asio::use_awaitable);
    if (reply.error) std::rethrow_exception(reply.error);
    if (!reply.execution) throw std::runtime_error("撮合核心未返回成交回报");
    co_return std::move(*reply.execution);
}

/// 提交一笔撤单并等到撤单回报（挂起期间不占线程）
inline asio::awaitable<CancelReport> await_cancel(CommandPipeline& pipeline, UserId uid,
                                                  OrderId order_id, SymbolId symbol) {
    OrderCommand command;
    command.uid = uid;
    command.order_id = order_id;
    command.symbol = symbol;
    auto reply = co_await detail::async_core_reply(detail::CoreSubmit{&pipeline, command, true},
                                                   asio::use_awaitable);
    if (reply.error) std::rethrow_exception(reply.error);
    if (!reply.cancellation) throw std::runtime_error("撮合核心未返回撤单回报");
    co_return std::move(*reply.cancellation);
}

} // namespace sim
