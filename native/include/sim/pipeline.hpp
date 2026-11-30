#pragma once

#include "sim/types.hpp"

#include <cstddef>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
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

class CommandPipeline {
public:
    using OrderProcessor = std::function<ExecutionReport(const OrderCommand&)>;
    using CancelProcessor = std::function<CancelReport(UserId, OrderId, SymbolId)>;
    using OrderResultProcessor = std::function<void(const OrderCommand&, const ExecutionReport&)>;
    using CancelResultProcessor = std::function<void(UserId, OrderId, SymbolId, const CancelReport&)>;
    using DroppedOrderResultProcessor = std::function<void(const OrderCommand&)>;
    using BeforePublish = std::function<void(const OrderCommand&, bool is_cancel)>;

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
