#pragma once

#include "sim/types.hpp"

#include <cstddef>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <string>

namespace sim {

enum class ProducerType { single, multi };

/// 等待策略。`busy_spin` / `busy_spin_hint` 对应 disruptor crate 3.x 的
/// `BusySpin` / `BusySpinWithSpinLoopHint`（上游只提供这两种）；
/// `yielding` / `sleeping` / `blocking` 是让既有配置字段真正生效的扩展实现。
enum class WaitStrategy { busy_spin, busy_spin_hint, yielding, blocking, sleeping };

struct PipelineSettings {
    std::size_t ring_buffer_size{65536};
    std::size_t command_channel_capacity{1024};
    std::size_t result_channel_capacity{4096};
    std::chrono::milliseconds execute_timeout{std::chrono::seconds(5)};
    std::size_t matching_engines_num{1};
    std::size_t risk_engines_num{1};
    ProducerType producer_type{ProducerType::single};
    WaitStrategy wait_strategy{WaitStrategy::busy_spin};
};

/// 异步提交的回复：一条回调承载"成交 / 撤单 / 失败"三种结局。
/// 回调在流水线的结果线程上执行，负责把结果转交给自己的事件循环
/// （接入层用 asio::post 投递回 io 线程）。
struct CoreReply {
    std::optional<ExecutionReport> execution;
    std::optional<CancelReport> cancellation;
    std::exception_ptr error;
};

class CommandPipeline {
public:
    using OrderProcessor = std::function<ExecutionReport(const OrderCommand&)>;
    using CancelProcessor = std::function<CancelReport(UserId, OrderId, SymbolId)>;
    using OrderResultProcessor = std::function<void(const OrderCommand&, const ExecutionReport&)>;
    using CancelResultProcessor = std::function<void(UserId, OrderId, SymbolId, const CancelReport&)>;
    using DroppedOrderResultProcessor = std::function<void(const OrderCommand&)>;
    using BeforePublish = std::function<void(const OrderCommand&, bool is_cancel)>;
    /// 异步结果回调。恰好被调用一次：正常结果、超时（CoreTimeout）、停机（CoreUnavailable）
    /// 或内部异常都走它；调用方拿到结果后自行决定在哪个线程继续。
    using AsyncCompletion = std::function<void(CoreReply)>;

    CommandPipeline(PipelineSettings settings, OrderProcessor order_processor,
                    CancelProcessor cancel_processor,
                    OrderResultProcessor order_result_processor = {},
                    CancelResultProcessor cancel_result_processor = {},
                    DroppedOrderResultProcessor dropped_order_result_processor = {},
                    BeforePublish before_publish = {});
    ~CommandPipeline();

    CommandPipeline(const CommandPipeline&) = delete;
    CommandPipeline& operator=(const CommandPipeline&) = delete;

    ExecutionReport submit_order(const OrderCommand& command);
    CancelReport submit_cancel(UserId uid, OrderId order_id, SymbolId symbol);

    /// 异步提交：立即返回、不占用调用线程，结果通过 completion 送达。
    /// 超时仍由流水线判定（execute_timeout）；与同步接口的差别只是"谁来等"：
    /// 同步接口让调用线程自旋等待，异步接口把等待权交给结果线程，因此
    /// 单条事件循环线程可以同时挂起任意多笔在途订单。
    void submit_order_async(const OrderCommand& command, AsyncCompletion completion);
    void submit_cancel_async(UserId uid, OrderId order_id, SymbolId symbol,
                             AsyncCompletion completion);

    const PipelineSettings& settings() const;
    /// 核心是否可受理新命令（停机中返回 false，供 /health 探针使用）
    bool available() const;

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

PipelineSettings parse_pipeline_settings(
    const std::function<std::string(const std::string&, const std::string&)>& get_value,
    const std::string& market_name);

} // namespace sim
