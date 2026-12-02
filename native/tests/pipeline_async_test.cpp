// 异步提交路径的单元测试（事件循环接入层完全依赖这几条语义）：
//   1. 并发异步提交：每笔恰好回调一次，结果与订单号一一对应；
//   2. 超时：撮合迟迟不返回时由流水线判超时，回调 CoreTimeout，且迟到结果不再重复回调；
//   3. 同步 + 异步混用：两条路径共用同一个槽池，互不干扰；
//   4. 结果阶段先行：记账回调跑完之后才把回报交给异步等待者（HTTP 应答依赖这点）；
//   5. 停机：在途异步请求被释放后，流水线可正常析构，不会卡死或重复回调。

#include "sim/errors.hpp"
#include "sim/pipeline.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <thread>
#include <vector>

namespace {

sim::ExecutionReport make_report(const sim::OrderCommand &command) {
    sim::ExecutionReport report;
    report.order_id = command.order_id;
    report.result_code = sim::ResultCode::success;
    report.accepted = true;
    report.leaves_qty = command.size;
    return report;
}

/// 等待条件成立，最多等 timeout；返回是否等到
template <typename Predicate>
bool wait_until(Predicate predicate, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return predicate();
}

/// 1) 并发异步提交：4 条提交线程 × 50 笔，全部回调、结果正确、恰好一次
void test_concurrent_async_submits() {
    sim::PipelineSettings settings;
    settings.producer_type = sim::ProducerType::multi; // 多线程提交走 CAS 抢序号路径
    settings.wait_strategy = sim::WaitStrategy::busy_spin_hint;
    std::atomic<std::uint64_t> matched{0};
    sim::CommandPipeline pipeline(
        settings, [&matched](const sim::OrderCommand &command) {
            matched.fetch_add(1, std::memory_order_relaxed);
            return make_report(command);
        },
        [](sim::UserId, sim::OrderId order_id, sim::SymbolId) {
            sim::CancelReport report;
            report.order_id = order_id;
            report.result_code = sim::ResultCode::success;
            report.accepted = true;
            return report;
        },
        [](const sim::OrderCommand &, const sim::ExecutionReport &) {});

    constexpr std::uint64_t kThreads = 4;
    constexpr std::uint64_t kPerThread = 50;
    std::atomic<std::uint64_t> completed{0};
    std::atomic<std::uint64_t> mismatched{0};
    std::atomic<std::uint64_t> errors{0};

    std::vector<std::thread> submitters;
    submitters.reserve(kThreads);
    for (std::uint64_t thread = 0; thread < kThreads; ++thread) {
        submitters.emplace_back([thread, &pipeline, &completed, &mismatched, &errors] {
            for (std::uint64_t index = 0; index < kPerThread; ++index) {
                sim::OrderCommand command;
                command.order_id = thread * 1000 + index + 1;
                command.size = 1;
                pipeline.submit_order_async(command, [&completed, &mismatched, &errors,
                                                      expected = command.order_id](sim::CoreReply reply) {
                    if (reply.error) {
                        errors.fetch_add(1, std::memory_order_relaxed);
                    } else if (!reply.execution || reply.execution->order_id != expected) {
                        mismatched.fetch_add(1, std::memory_order_relaxed);
                    }
                    completed.fetch_add(1, std::memory_order_relaxed);
                });
            }
        });
    }
    for (auto &submitter : submitters) submitter.join();

    assert(wait_until([&completed] { return completed.load() == kThreads * kPerThread; },
                      std::chrono::seconds(5)));
    assert(errors.load() == 0);
    assert(mismatched.load() == 0);
    assert(matched.load() == kThreads * kPerThread);
    // 给"迟到结果"留出观察窗口：不允许出现第二次回调
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    assert(completed.load() == kThreads * kPerThread);
    std::cout << "并发异步提交通过（" << kThreads * kPerThread << " 笔，各回调一次）\n";
}

/// 2) 超时：撮合阻塞超过 execute_timeout 时回调 CoreTimeout，迟到结果被丢弃
void test_async_timeout() {
    sim::PipelineSettings settings;
    settings.execute_timeout = std::chrono::milliseconds(100);
    settings.wait_strategy = sim::WaitStrategy::busy_spin_hint;
    std::atomic_bool release_processor{false};
    std::atomic_bool processor_entered{false};
    sim::CommandPipeline pipeline(
        settings,
        [&release_processor, &processor_entered](const sim::OrderCommand &command) {
            processor_entered.store(true, std::memory_order_release);
            while (!release_processor.load(std::memory_order_acquire))
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            return make_report(command);
        },
        [](sim::UserId, sim::OrderId order_id, sim::SymbolId) {
            sim::CancelReport report;
            report.order_id = order_id;
            return report;
        });

    std::atomic<std::uint64_t> completed{0};
    std::atomic<std::uint64_t> timeouts{0};
    std::atomic<std::uint64_t> successes{0};
    sim::OrderCommand command;
    command.order_id = 7;
    command.size = 1;
    pipeline.submit_order_async(command, [&completed, &timeouts, &successes](sim::CoreReply reply) {
        if (reply.error) {
            try {
                std::rethrow_exception(reply.error);
            } catch (const sim::CoreTimeout &) {
                timeouts.fetch_add(1, std::memory_order_relaxed);
            } catch (...) {
                // 其它异常不计入超时
            }
        } else {
            successes.fetch_add(1, std::memory_order_relaxed);
        }
        completed.fetch_add(1, std::memory_order_relaxed);
    });

    const auto entered = wait_until([&processor_entered] { return processor_entered.load(); },
                                    std::chrono::seconds(2));
    assert(entered);
    const auto timed_out = wait_until([&completed] { return completed.load() >= 1; },
                                      std::chrono::seconds(2));
    assert(timed_out);
    assert(timeouts.load() == 1);

    // 放行撮合：迟到结果必须被丢弃，不能再回调一次
    release_processor.store(true, std::memory_order_release);
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    assert(completed.load() == 1);
    assert(successes.load() == 0);
    std::cout << "异步超时通过（CoreTimeout 一次，迟到结果被丢弃）\n";
}

/// 3) 同步 + 异步混用：同一槽池、同一撮合线程，各自拿到自己的回报
void test_sync_and_async_mixed() {
    sim::PipelineSettings settings;
    settings.wait_strategy = sim::WaitStrategy::busy_spin_hint;
    sim::CommandPipeline pipeline(
        settings, [](const sim::OrderCommand &command) { return make_report(command); },
        [](sim::UserId, sim::OrderId order_id, sim::SymbolId) {
            sim::CancelReport report;
            report.order_id = order_id;
            report.accepted = true;
            return report;
        });

    std::atomic<std::uint64_t> async_completed{0};
    for (std::uint64_t index = 0; index < 32; ++index) {
        sim::OrderCommand command;
        command.order_id = 100 + index;
        command.size = 1;
        pipeline.submit_order_async(
            command, [&async_completed, expected = command.order_id](sim::CoreReply reply) {
                assert(!reply.error);
                assert(reply.execution && reply.execution->order_id == expected);
                async_completed.fetch_add(1, std::memory_order_relaxed);
            });
    }
    for (std::uint64_t index = 0; index < 32; ++index) {
        sim::OrderCommand command;
        command.order_id = 200 + index;
        command.size = 1;
        assert(pipeline.submit_order(command).order_id == command.order_id);
    }
    assert(wait_until([&async_completed] { return async_completed.load() == 32; },
                      std::chrono::seconds(5)));

    // 撤单也支持异步
    std::atomic<std::uint64_t> cancel_completed{0};
    pipeline.submit_cancel_async(10001, 200, 600000, [&cancel_completed](sim::CoreReply reply) {
        assert(!reply.error);
        assert(reply.cancellation && reply.cancellation->order_id == 200);
        cancel_completed.fetch_add(1, std::memory_order_relaxed);
    });
    assert(wait_until([&cancel_completed] { return cancel_completed.load() == 1; },
                      std::chrono::seconds(5)));
    std::cout << "同步 + 异步混用通过\n";
}

/// 4) 结果阶段先行：记账回调必须跑完才把回报交给异步等待者
void test_result_stage_precedes_completion() {
    sim::PipelineSettings settings;
    settings.wait_strategy = sim::WaitStrategy::busy_spin_hint;
    std::atomic<std::uint64_t> booked{0};
    std::atomic<std::uint64_t> observed_booked{0};
    sim::CommandPipeline pipeline(
        settings, [](const sim::OrderCommand &command) { return make_report(command); },
        [](sim::UserId, sim::OrderId order_id, sim::SymbolId) {
            sim::CancelReport report;
            report.order_id = order_id;
            return report;
        },
        [&booked](const sim::OrderCommand &, const sim::ExecutionReport &) {
            booked.fetch_add(1, std::memory_order_release);
        });

    std::atomic<std::uint64_t> completed{0};
    for (std::uint64_t index = 0; index < 16; ++index) {
        sim::OrderCommand command;
        command.order_id = 300 + index;
        command.size = 1;
        pipeline.submit_order_async(command, [&booked, &observed_booked, &completed](sim::CoreReply) {
            observed_booked.store(booked.load(std::memory_order_acquire), std::memory_order_release);
            completed.fetch_add(1, std::memory_order_relaxed);
        });
    }
    assert(wait_until([&completed] { return completed.load() == 16; }, std::chrono::seconds(5)));
    assert(booked.load() == 16);
    assert(observed_booked.load() == 16); // 回调里能看见记账已完成
    std::cout << "记账先于回调通过\n";
}

/// 5) 停机：在途异步请求不阻塞析构，也不重复回调
void test_shutdown_with_inflight_requests() {
    sim::PipelineSettings settings;
    settings.execute_timeout = std::chrono::seconds(30);
    settings.wait_strategy = sim::WaitStrategy::busy_spin_hint;
    std::atomic<std::uint64_t> completed{0};
    {
        sim::CommandPipeline pipeline(
            settings, [](const sim::OrderCommand &command) { return make_report(command); },
            [](sim::UserId, sim::OrderId order_id, sim::SymbolId) {
                sim::CancelReport report;
                report.order_id = order_id;
                return report;
            });
        for (std::uint64_t index = 0; index < 8; ++index) {
            sim::OrderCommand command;
            command.order_id = 400 + index;
            command.size = 1;
            pipeline.submit_order_async(command, [&completed](sim::CoreReply) {
                completed.fetch_add(1, std::memory_order_relaxed);
            });
        }
        // 立刻析构：结果线程 join 之后不会再有回调；这里只要求不卡死、不崩溃
    }
    assert(completed.load() == 8);
    std::cout << "停机析构通过（在途 " << completed.load() << " 笔已了结）\n";
}

} // namespace

int main() {
    test_concurrent_async_submits();
    test_async_timeout();
    test_sync_and_async_mixed();
    test_result_stage_precedes_completion();
    test_shutdown_with_inflight_requests();
    std::cout << "全部异步流水线测试通过\n";
    return 0;
}
