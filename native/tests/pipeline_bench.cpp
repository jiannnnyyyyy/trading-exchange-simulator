// 流水线微基准：用于对比"简化版 Disruptor"与"还原版 Disruptor"的提交路径开销。
//
// 测量的是完整链路：提交 -> 入口队列 -> 环形缓冲 -> 撮合(桩函数) -> 结果通道 ->
// 结果线程记账 -> 唤醒提交方。不包含 HTTP/网关，避免网络噪声掩盖内核差异。
//
// 用法: exchange_simulator_pipeline_bench [每个线程的提交笔数]

#include "sim/pipeline.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct Phase {
    std::string name;
    double nanos_per_op{};
    double throughput{};
};

sim::ExecutionReport make_report(const sim::OrderCommand &command) {
    sim::ExecutionReport report;
    report.order_id = command.order_id;
    report.result_code = sim::ResultCode::success;
    report.accepted = true;
    report.leaves_qty = command.size;
    return report;
}

sim::CancelReport make_cancel_report(sim::OrderId order_id) {
    sim::CancelReport report;
    report.order_id = order_id;
    report.result_code = sim::ResultCode::success;
    report.accepted = true;
    return report;
}

/// 提交 total 笔订单，producers 个线程并发；返回每笔平均纳秒数。
Phase run_phase(const std::string &name, sim::PipelineSettings settings, std::uint64_t producers,
                std::uint64_t per_producer) {
    std::atomic<std::uint64_t> processed{0};
    std::atomic<std::uint64_t> recorded{0};
    const auto total = producers * per_producer;

    sim::CommandPipeline pipeline(
        settings,
        [&processed](const sim::OrderCommand &command) {
            ++processed;
            return make_report(command);
        },
        [](sim::UserId, sim::OrderId order_id, sim::SymbolId) { return make_cancel_report(order_id); },
        [&recorded](const sim::OrderCommand &, const sim::ExecutionReport &) { ++recorded; });

    std::vector<std::thread> threads;
    threads.reserve(producers);
    const auto started = Clock::now();
    for (std::uint64_t producer = 0; producer < producers; ++producer) {
        threads.emplace_back([&pipeline, producer, per_producer] {
            for (std::uint64_t index = 0; index < per_producer; ++index) {
                sim::OrderCommand command;
                command.uid = 10001;
                command.order_id = producer * per_producer + index + 1;
                command.symbol = 600000;
                command.price = 1000;
                command.reserve_price = 1000;
                command.size = 100;
                if (!pipeline.submit_order(command).accepted) std::abort();
            }
        });
    }
    for (auto &thread : threads) thread.join();
    const auto elapsed = std::chrono::duration<double>(Clock::now() - started).count();

    if (processed.load() != total || recorded.load() != total) {
        std::cerr << "阶段 " << name << " 丢失命令: 处理=" << processed.load()
                  << " 记账=" << recorded.load() << " 期望=" << total << '\n';
        std::abort();
    }

    Phase phase;
    phase.name = name;
    phase.nanos_per_op = elapsed * 1e9 / static_cast<double>(total);
    phase.throughput = static_cast<double>(total) / elapsed;
    return phase;
}

void print(const std::vector<Phase> &phases) {
    std::cout << std::left << std::setw(34) << "阶段" << std::right << std::setw(14) << "ns/笔"
              << std::setw(18) << "万笔/秒" << '\n';
    std::cout << std::string(66, '-') << '\n';
    for (const auto &phase : phases) {
        std::cout << std::left << std::setw(34) << phase.name << std::right << std::setw(14)
                  << std::fixed << std::setprecision(1) << phase.nanos_per_op << std::setw(18)
                  << std::setprecision(2) << phase.throughput / 10000.0 << '\n';
    }
}

} // namespace

int main(int argc, char **argv) {
    std::uint64_t per_producer = 200000;
    if (argc > 1) per_producer = std::stoull(argv[1]);

    std::vector<Phase> phases;

    sim::PipelineSettings base;
    // 结果通道开大一些，避免压测时因容量溢出进入"丢弃+超时"路径，掩盖内核本身的开销
    base.result_channel_capacity = 16384;

    sim::PipelineSettings single = base;
    single.producer_type = sim::ProducerType::single;
    single.wait_strategy = sim::WaitStrategy::busy_spin;
    phases.push_back(run_phase("单生产者/BusySpin", single, 1, per_producer));

    sim::PipelineSettings single_yielding = single;
    single_yielding.wait_strategy = sim::WaitStrategy::yielding;
    phases.push_back(run_phase("单生产者/Yielding", single_yielding, 1, per_producer / 2));

    sim::PipelineSettings single_blocking = single;
    single_blocking.wait_strategy = sim::WaitStrategy::blocking;
    phases.push_back(run_phase("单生产者/Blocking", single_blocking, 1, per_producer / 2));

    sim::PipelineSettings multi = base;
    multi.producer_type = sim::ProducerType::multi;
    multi.wait_strategy = sim::WaitStrategy::busy_spin;
    phases.push_back(run_phase("4 生产者/BusySpin", multi, 4, per_producer / 4));

    sim::PipelineSettings multi_hint = multi;
    multi_hint.wait_strategy = sim::WaitStrategy::busy_spin_hint;
    phases.push_back(run_phase("4 生产者/BusySpinHint", multi_hint, 4, per_producer / 4));

    sim::PipelineSettings small_ring = multi;
    small_ring.ring_buffer_size = 64;
    phases.push_back(run_phase("4 生产者/环 64 (高压)", small_ring, 4, per_producer / 4));

    print(phases);
    return 0;
}
