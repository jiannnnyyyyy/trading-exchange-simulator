#include "sim/base_info.hpp"
#include "sim/errors.hpp"
#include "sim/matching_core.hpp"
#include "sim/pipeline.hpp"
#include "sim/protocol.hpp"
#include "sim/runtime.hpp"
#include "sim/wal.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace
{

    std::filesystem::path write_fixture(const std::string &name, const std::string &content)
    {
        static std::atomic<unsigned> sequence{0};
        const auto directory = std::filesystem::temp_directory_path();
        const auto path = directory / ("exsim_test_" + std::to_string(sequence.fetch_add(1)) + "_" + name);
        std::ofstream output(path, std::ios::binary | std::ios::trunc);
        output << content;
        output.close();
        return path;
    }

    sim::ExecutionReport place(sim::MatchingCore &core, sim::OrderCommand command)
    {
        return core.place_order(command);
    }

} // namespace

int main()
{
    // ── 撮合与账务 ──────────────────────────────────────────────────
    sim::MatchingCore core;
    core.configure_shards(4, 4);
    core.add_symbol({600000, 0, 1, 840, 1, 1, 1, 1, 0, 0});
    const auto add_user_10 = core.add_user(10);
    const auto add_user_20 = core.add_user(20);
    assert(add_user_10 == sim::ResultCode::success);
    assert(add_user_20 == sim::ResultCode::success);
    assert(core.adjust_balance(10, 840, 100000) == sim::ResultCode::success);
    assert(core.adjust_balance(20, 1, 100) == sim::ResultCode::success);

    sim::OrderCommand ask;
    ask.uid = 20;
    ask.order_id = 1;
    ask.symbol = 600000;
    ask.price = 100;
    ask.reserve_price = 100;
    ask.size = 10;
    ask.side = sim::Side::ask;
    const auto resting = place(core, ask);
    assert(resting.accepted && resting.leaves_qty == 10);
    assert(core.balance(20, 1) == 90); // 卖单冻结 10 * base_scale_k

    sim::OrderCommand bid;
    bid.uid = 10;
    bid.order_id = 2;
    bid.symbol = 600000;
    bid.price = 100;
    bid.reserve_price = 100;
    bid.size = 4;
    bid.side = sim::Side::bid;
    const auto filled = place(core, bid);
    assert(filled.accepted && filled.leaves_qty == 0);
    assert(filled.trades.size() == 1);
    assert(filled.trades.front().size == 4);
    assert(filled.trades.front().price == 100);
    assert(core.balance(10, 1) == 4);
    assert(core.balance(20, 840) == 396); // 400 货款 - 4 手续费

    // 未知标的：撮合簿里没有，直接拒绝且不动账
    const auto balance_before_unknown = core.balance(10, 840).value();
    auto unknown_symbol = bid;
    unknown_symbol.order_id = 7;
    unknown_symbol.symbol = 123456;
    const auto unknown_symbol_result = place(core, unknown_symbol);
    assert(unknown_symbol_result.result_code == sim::ResultCode::matching_invalid_order_book_id);
    assert(unknown_symbol_result.leaves_qty == unknown_symbol.size);
    assert(core.balance(10, 840).value() == balance_before_unknown);

    // 不存在的用户
    auto unknown_user = bid;
    unknown_user.order_id = 8;
    unknown_user.uid = 999;
    assert(place(core, unknown_user).result_code == sim::ResultCode::auth_invalid_user);

    // 撤单：卖方退回剩余商品
    const auto cancelled = core.cancel_order(20, 1);
    assert(cancelled.accepted && cancelled.leaves_qty == 0);
    assert(core.balance(20, 1) == 96);
    assert(core.cancel_order(20, 1).result_code == sim::ResultCode::matching_unknown_order_id);

    // FOK_BUDGET：预算满足即整笔成交
    ask.order_id = 5;
    ask.size = 1;
    const auto budget_maker = place(core, ask);
    assert(budget_maker.accepted && budget_maker.leaves_qty == 1);

    sim::OrderCommand budget_bid;
    budget_bid.uid = 10;
    budget_bid.order_id = 3;
    budget_bid.symbol = 600000;
    budget_bid.price = 1000;
    budget_bid.reserve_price = 1000;
    budget_bid.size = 1;
    budget_bid.side = sim::Side::bid;
    budget_bid.type = sim::OrderType::fok_budget;
    const auto budget_filled = place(core, budget_bid);
    assert(budget_filled.accepted && budget_filled.leaves_qty == 0);
    assert(budget_filled.trades.size() == 1);
    assert(budget_filled.trades.front().type == sim::EventType::trade);

    // 不支持的订单类型：拒绝并全额解冻（不能受理后把资金扣在手里）
    const auto balance_before_unsupported = core.balance(10, 840).value();
    auto unsupported_fok = budget_bid;
    unsupported_fok.order_id = 9;
    unsupported_fok.type = sim::OrderType::fok;
    const auto unsupported_result = place(core, unsupported_fok);
    assert(unsupported_result.result_code == sim::ResultCode::unsupported_command);
    assert(!unsupported_result.accepted);
    assert(unsupported_result.leaves_qty == unsupported_fok.size);
    assert(core.balance(10, 840).value() == balance_before_unsupported);

    // IOC：未成交部分立刻作废，并按冻结口径全额解冻
    sim::OrderCommand ioc_bid;
    ioc_bid.uid = 10;
    ioc_bid.order_id = 4;
    ioc_bid.symbol = 600000;
    ioc_bid.price = 1000;
    ioc_bid.reserve_price = 1000;
    ioc_bid.size = 2;
    ioc_bid.side = sim::Side::bid;
    ioc_bid.type = sim::OrderType::ioc;
    ask.order_id = 6;
    const auto ioc_maker = place(core, ask);
    assert(ioc_maker.accepted && ioc_maker.leaves_qty == 1);
    const auto before_ioc = core.balance(10, 840).value();
    const auto ioc_result = place(core, ioc_bid);
    assert(ioc_result.accepted && ioc_result.leaves_qty == 1);
    // 冻结 2*1000+2=2002，成交 1 手退差价 (1000-100)=900，剩余 1 手全额退 1000+1
    assert(core.balance(10, 840).value() == before_ioc - 2002 + 900 + 1001);

    // 撤单全额解冻（买方本金 + 手续费）
    sim::OrderCommand resting_bid;
    resting_bid.uid = 10;
    resting_bid.order_id = 11;
    resting_bid.symbol = 600000;
    resting_bid.price = 100;
    resting_bid.reserve_price = 100;
    resting_bid.size = 2;
    resting_bid.side = sim::Side::bid;
    const auto bid_resting = place(core, resting_bid);
    assert(bid_resting.accepted && bid_resting.leaves_qty == 2);
    const auto balance_before_cancel = core.balance(10, 840).value();
    const auto bid_cancel = core.cancel_order(10, 11);
    assert(bid_cancel.accepted);
    assert(core.balance(10, 840).value() == balance_before_cancel + 202);

    // FOK_BUDGET 预算不足：整笔拒绝（挂单仍在簿上，预算 > 限价则不满足）
    sim::MatchingCore budget_core;
    budget_core.configure_shards(1, 1);
    budget_core.add_symbol({700000, 0, 1, 840, 1, 1, 0, 0, 0, 0});
    assert(budget_core.add_user(1) == sim::ResultCode::success);
    assert(budget_core.add_user(2) == sim::ResultCode::success);
    assert(budget_core.adjust_balance(1, 840, 10000) == sim::ResultCode::success);
    assert(budget_core.adjust_balance(2, 1, 10000) == sim::ResultCode::success);
    sim::OrderCommand budget_ask;
    budget_ask.uid = 2;
    budget_ask.order_id = 21;
    budget_ask.symbol = 700000;
    budget_ask.price = 100;
    budget_ask.reserve_price = 100;
    budget_ask.size = 3;
    budget_ask.side = sim::Side::ask;
    assert(place(budget_core, budget_ask).accepted);
    sim::OrderCommand tight_budget;
    tight_budget.uid = 1;
    tight_budget.order_id = 22;
    tight_budget.symbol = 700000;
    tight_budget.price = 200; // 3 手需要 300，限价 200 不够
    tight_budget.reserve_price = 200;
    tight_budget.size = 3;
    tight_budget.side = sim::Side::bid;
    tight_budget.type = sim::OrderType::fok_budget;
    const auto price_limited_budget = place(budget_core, tight_budget);
    assert(price_limited_budget.accepted && price_limited_budget.leaves_qty == 3);
    assert(price_limited_budget.trades.size() == 1);
    assert(price_limited_budget.trades.front().type == sim::EventType::reject);
    assert(budget_core.balance(1, 840) == 10000); // 被拒绝后资金回到原状

    // ── 基础数据加载 ────────────────────────────────────────────────
    const auto symbols = write_fixture("symbols.csv",
                                       "# comment\nsymbolId,type,baseCurrency,quoteCurrency,baseScaleK,"
                                       "quoteScaleK,takerFee,makerFee,marginBuy,marginSell\n"
                                       "600001,0,1,840,100,1,3,2,0,0\r\n");
    const auto loaded = sim::load_symbol_info(symbols.string());
    std::filesystem::remove(symbols);
    assert(loaded.size() == 1);
    assert(loaded.front().symbol_id == 600001);

    const auto bad_symbols = write_fixture("bad_symbols.csv",
                                           "symbolId,type,baseCurrency,quoteCurrency,baseScaleK,"
                                           "quoteScaleK,takerFee,makerFee,marginBuy,marginSell\n"
                                           "600002,0,1,840,oops,1,3,2,0,0\n");
    bool bad_symbols_threw = false;
    try
    {
        (void)sim::load_symbol_info(bad_symbols.string());
    }
    catch (const std::runtime_error &)
    {
        bad_symbols_threw = true;
    }
    std::filesystem::remove(bad_symbols);
    assert(bad_symbols_threw);

    const auto accounts = write_fixture("accounts.csv", "uid,currency,amount\n10001,840,1000\n");
    const auto loaded_accounts = sim::load_account_info(accounts.string());
    std::filesystem::remove(accounts);
    assert(loaded_accounts.size() == 1 && loaded_accounts.front().amount == 1000);

    // ── 协议编解码 ──────────────────────────────────────────────────
    const std::vector<std::uint8_t> heartbeat_body;
    auto frame_bytes = sim::protocol::encode_sse_frame(33, 42, heartbeat_body);
    sim::protocol::Frame frame;
    assert(sim::protocol::decode_sse_frame(frame_bytes, frame));
    assert(frame.type == 33 && frame.sequence == 42 && frame.body.empty());

    // 校验和不对必须抛错（喂给网关后等价于断链）
    auto corrupted = sim::protocol::encode_sse_frame(33, 43, heartbeat_body);
    corrupted[corrupted.size() - 1] ^= 0xFF;
    bool checksum_rejected = false;
    try
    {
        sim::protocol::Frame rejected;
        (void)sim::protocol::decode_sse_frame(corrupted, rejected);
    }
    catch (const std::runtime_error &)
    {
        checksum_rejected = true;
    }
    assert(checksum_rejected);

    const auto szse_bytes = sim::protocol::encode_szse_frame(3, heartbeat_body);
    auto mutable_szse = szse_bytes;
    assert(sim::protocol::decode_szse_frame(mutable_szse, frame));
    assert(frame.type == 3 && frame.body.empty());

    // ── 原生 WAL ────────────────────────────────────────────────────
    {
        const auto wal_path = write_fixture("wal.log", "");
        {
            sim::Wal wal(wal_path.string());
            sim::WalEvent event;
            event.kind = sim::WalKind::add_user;
            event.payload[0] = 10001;
            wal.append(event);
            event.kind = sim::WalKind::place;
            event.payload[0] = 10001;
            event.payload[1] = 500;
            event.payload[2] = 600000;
            event.payload[3] = 100;
            event.payload[4] = 100;
            event.payload[5] = 7;
            event.payload[6] = 0;
            event.payload[7] = static_cast<std::int64_t>(sim::OrderType::gtc);
            event.payload[8] = std::numeric_limits<std::int64_t>::min();
            wal.append(event);
        }
        // 追加一条残缺记录：重放必须停在它前面而不是崩掉
        {
            std::ofstream tail(wal_path, std::ios::binary | std::ios::app);
            tail << "EXS";
        }
        {
            sim::Wal reader(wal_path.string());
            assert(reader.has_records());
            std::vector<sim::WalEvent> replayed;
            const auto count = reader.replay(
                [&replayed](const sim::WalEvent &event)
                {
                    replayed.push_back(event);
                    return true;
                });
            assert(count == 2);
            assert(replayed[0].kind == sim::WalKind::add_user && replayed[0].payload[0] == 10001);
            assert(replayed[1].kind == sim::WalKind::place && replayed[1].payload[1] == 500);
        }
        std::filesystem::remove(wal_path);
    }

    // ── 流水线：多生产者 + 批量发布 ─────────────────────────────────
    sim::PipelineSettings settings;
    settings.ring_buffer_size = 8;
    settings.producer_type = sim::ProducerType::multi;
    std::atomic<std::uint64_t> processed{0};
    sim::CommandPipeline pipeline(settings,
                                  [&processed](const sim::OrderCommand &command)
                                  {
                                      ++processed;
                                      sim::ExecutionReport report;
                                      report.order_id = command.order_id;
                                      report.result_code = sim::ResultCode::success;
                                      report.accepted = true;
                                      report.leaves_qty = command.size;
                                      return report;
                                  },
                                  [](sim::UserId, sim::OrderId order_id, sim::SymbolId)
                                  {
                                      sim::CancelReport report;
                                      report.order_id = order_id;
                                      report.result_code = sim::ResultCode::matching_unknown_order_id;
                                      return report;
                                  });
    std::vector<std::thread> producers;
    for (std::uint64_t producer = 0; producer < 4; ++producer)
    {
        producers.emplace_back([producer, &pipeline]
                               {
            for (std::uint64_t index = 0; index < 40; ++index)
            {
                sim::OrderCommand command;
                command.order_id = producer * 1000 + index + 1;
                command.size = 1;
                assert(pipeline.submit_order(command).accepted);
            } });
    }
    for (auto &producer : producers) producer.join();
    assert(processed == 160);
    assert(pipeline.available());

    // ── 入口背压 ────────────────────────────────────────────────────
    sim::PipelineSettings backpressure_settings;
    backpressure_settings.ring_buffer_size = 1;
    backpressure_settings.command_channel_capacity = 1;
    backpressure_settings.producer_type = sim::ProducerType::multi;
    backpressure_settings.wait_strategy = sim::WaitStrategy::blocking;
    std::mutex gate_mutex;
    std::condition_variable gate_changed;
    bool first_command_started = false;
    bool release_first_command = false;
    sim::CommandPipeline backpressure_pipeline(backpressure_settings,
                                               [&gate_mutex, &gate_changed, &first_command_started, &release_first_command](const sim::OrderCommand &command)
                                               {
                                                   if (command.order_id == 1)
                                                   {
                                                       std::unique_lock lock(gate_mutex);
                                                       first_command_started = true;
                                                       gate_changed.notify_all();
                                                       gate_changed.wait(lock, [&release_first_command] { return release_first_command; });
                                                   }
                                                   sim::ExecutionReport report;
                                                   report.order_id = command.order_id;
                                                   report.result_code = sim::ResultCode::success;
                                                   report.accepted = true;
                                                   return report;
                                               },
                                               [](sim::UserId, sim::OrderId order_id, sim::SymbolId)
                                               {
                                                   sim::CancelReport report;
                                                   report.order_id = order_id;
                                                   return report;
                                               });
    auto submit_backpressure_order = [&backpressure_pipeline](std::uint64_t order_id)
    {
        sim::OrderCommand command;
        command.order_id = order_id;
        return backpressure_pipeline.submit_order(command).accepted;
    };
    std::thread first_submitter([&] { assert(submit_backpressure_order(1)); });
    {
        std::unique_lock lock(gate_mutex);
        gate_changed.wait(lock, [&first_command_started] { return first_command_started; });
    }
    std::thread second_submitter([&] { assert(submit_backpressure_order(2)); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::atomic_bool third_finished{false};
    std::thread third_submitter([&]
                                {
        assert(submit_backpressure_order(3));
        third_finished.store(true); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    assert(!third_finished.load());
    std::atomic_bool fourth_submitted{false};
    std::thread fourth_submitter([&]
                                 {
        assert(submit_backpressure_order(4));
        fourth_submitted.store(true); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    assert(!fourth_submitted.load());
    {
        std::lock_guard lock(gate_mutex);
        release_first_command = true;
    }
    gate_changed.notify_all();
    first_submitter.join();
    second_submitter.join();
    third_submitter.join();
    fourth_submitter.join();
    assert(third_finished.load());
    assert(fourth_submitted.load());

    // ── 结果通道溢出：丢弃 + 超时 ───────────────────────────────────
    sim::PipelineSettings result_backpressure_settings;
    result_backpressure_settings.ring_buffer_size = 8;
    result_backpressure_settings.command_channel_capacity = 8;
    result_backpressure_settings.result_channel_capacity = 1;
    result_backpressure_settings.execute_timeout = std::chrono::milliseconds(100);
    std::mutex result_gate_mutex;
    std::condition_variable result_gate_changed;
    bool first_result_started = false;
    bool release_first_result = false;
    std::atomic_uint dropped_results{0};
    sim::CommandPipeline result_backpressure_pipeline(result_backpressure_settings,
                                                      [](const sim::OrderCommand &command)
                                                      {
                                                          sim::ExecutionReport report;
                                                          report.order_id = command.order_id;
                                                          report.result_code = sim::ResultCode::success;
                                                          report.accepted = true;
                                                          return report;
                                                      },
                                                      [](sim::UserId, sim::OrderId order_id, sim::SymbolId)
                                                      {
                                                          sim::CancelReport report;
                                                          report.order_id = order_id;
                                                          return report;
                                                      },
                                                      [&result_gate_mutex, &result_gate_changed, &first_result_started, &release_first_result](const sim::OrderCommand &command, const sim::ExecutionReport &)
                                                      {
                                                          if (command.order_id != 1) return;
                                                          std::unique_lock lock(result_gate_mutex);
                                                          first_result_started = true;
                                                          result_gate_changed.notify_all();
                                                          result_gate_changed.wait(lock, [&release_first_result] { return release_first_result; });
                                                      },
                                                      {},
                                                      [&dropped_results](const sim::OrderCommand &) { ++dropped_results; });
    std::atomic_bool first_result_finished{false};
    std::atomic_bool second_result_finished{false};
    std::atomic_bool first_result_timed_out{false};
    std::atomic_bool second_result_timed_out{false};
    std::atomic_bool third_timed_out{false};
    auto submit_result_backpressure_order = [&result_backpressure_pipeline](std::uint64_t id)
    {
        sim::OrderCommand command;
        command.order_id = id;
        return result_backpressure_pipeline.submit_order(command).accepted;
    };
    std::thread first_result_submitter([&]
                                       {
        try { (void)submit_result_backpressure_order(1); }
        catch (const sim::CoreTimeout &) { first_result_timed_out.store(true); }
        first_result_finished.store(true); });
    {
        std::unique_lock lock(result_gate_mutex);
        result_gate_changed.wait(lock, [&first_result_started] { return first_result_started; });
    }
    std::thread second_result_submitter([&]
                                        {
        try { (void)submit_result_backpressure_order(2); }
        catch (const sim::CoreTimeout &) { second_result_timed_out.store(true); }
        second_result_finished.store(true); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::thread third_result_submitter([&]
                                       {
        try { (void)submit_result_backpressure_order(3); }
        catch (const sim::CoreTimeout &) { third_timed_out.store(true); } });
    third_result_submitter.join();
    assert(third_timed_out.load());
    {
        std::lock_guard lock(result_gate_mutex);
        release_first_result = true;
    }
    result_gate_changed.notify_all();
    first_result_submitter.join();
    second_result_submitter.join();
    assert(first_result_finished.load() && second_result_finished.load());
    assert(first_result_timed_out.load() && second_result_timed_out.load());
    for (int attempt = 0; attempt < 200 && dropped_results.load() == 0; ++attempt)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    assert(dropped_results == 1);

    // ── 配置解析 ────────────────────────────────────────────────────
    const auto parsed_settings = sim::parse_pipeline_settings(
        [](const std::string &key, const std::string &fallback)
        {
            if (key == "sse.matcher.core.ring_buffer_size") return std::string("1024");
            if (key == "sse.matcher.core.matching_engines_num") return std::string("4");
            if (key == "sse.matcher.core.risk_engines_num") return std::string("2");
            if (key == "sse.matcher.core.producer_type") return std::string("Multi");
            if (key == "sse.matcher.core.wait_strategy") return std::string("Blocking");
            return fallback;
        },
        "sse");
    assert(parsed_settings.ring_buffer_size == 1024);
    assert(parsed_settings.matching_engines_num == 4);
    assert(parsed_settings.risk_engines_num == 2);
    assert(parsed_settings.producer_type == sim::ProducerType::multi);
    assert(parsed_settings.wait_strategy == sim::WaitStrategy::blocking);

    for (const std::string invalid_shard : {"matching_engines_num", "risk_engines_num"})
    {
        bool invalid_shard_count_rejected = false;
        try
        {
            sim::parse_pipeline_settings(
                [&invalid_shard](const std::string &key, const std::string &fallback)
                {
                    if (key == "sse.matcher.core." + invalid_shard) return std::string("3");
                    return fallback;
                },
                "sse");
        }
        catch (const std::runtime_error &)
        {
            invalid_shard_count_rejected = true;
        }
        assert(invalid_shard_count_rejected);
    }

    for (const auto [risk_shards, matching_shards] : {std::pair<std::size_t, std::size_t>{3, 1}, {1, 3}})
    {
        sim::MatchingCore invalid_shard_core;
        bool direct_invalid_shard_count_rejected = false;
        try
        {
            invalid_shard_core.configure_shards(risk_shards, matching_shards);
        }
        catch (const std::runtime_error &)
        {
            direct_invalid_shard_count_rejected = true;
        }
        assert(direct_invalid_shard_count_rejected);
    }

    const auto hint_settings = sim::parse_pipeline_settings(
        [](const std::string &key, const std::string &fallback)
        {
            if (key == "sse.matcher.core.wait_strategy") return std::string("BusySpinHint");
            return fallback;
        },
        "sse");
    assert(hint_settings.wait_strategy == sim::WaitStrategy::busy_spin_hint);

    // ── 小环批量发布 + 发布前钩子失败 ───────────────────────────────
    {
        sim::PipelineSettings small_ring_settings;
        small_ring_settings.ring_buffer_size = 8;
        small_ring_settings.wait_strategy = sim::WaitStrategy::busy_spin_hint;
        std::vector<std::uint64_t> seen;
        std::mutex seen_mutex;
        sim::CommandPipeline small_ring(small_ring_settings,
                                        [](const sim::OrderCommand &command)
                                        {
                                            sim::ExecutionReport report;
                                            report.order_id = command.order_id;
                                            report.result_code = sim::ResultCode::success;
                                            report.accepted = true;
                                            report.leaves_qty = command.size;
                                            return report;
                                        },
                                        [](sim::UserId, sim::OrderId order_id, sim::SymbolId)
                                        {
                                            sim::CancelReport report;
                                            report.order_id = order_id;
                                            report.accepted = true;
                                            return report;
                                        },
                                        [&seen, &seen_mutex](const sim::OrderCommand &command, const sim::ExecutionReport &)
                                        {
                                            std::lock_guard lock(seen_mutex);
                                            seen.push_back(command.order_id);
                                        });
        for (std::uint64_t index = 0; index < 200; ++index)
        {
            sim::OrderCommand command;
            command.order_id = index + 1;
            command.size = 1;
            assert(small_ring.submit_order(command).order_id == index + 1);
        }
        assert(seen.size() == 200);
        for (std::size_t index = 0; index < seen.size(); ++index) assert(seen[index] == index + 1);
    }

    {
        sim::PipelineSettings hook_settings;
        hook_settings.ring_buffer_size = 8;
        std::atomic<std::uint64_t> matched{0};
        sim::CommandPipeline hook_pipeline(hook_settings,
                                           [&matched](const sim::OrderCommand &command)
                                           {
                                               ++matched;
                                               sim::ExecutionReport report;
                                               report.order_id = command.order_id;
                                               report.result_code = sim::ResultCode::success;
                                               report.accepted = true;
                                               return report;
                                           },
                                           [](sim::UserId, sim::OrderId order_id, sim::SymbolId)
                                           {
                                               sim::CancelReport report;
                                               report.order_id = order_id;
                                               return report;
                                           },
                                           {},
                                           {},
                                           {},
                                           [](const sim::OrderCommand &command, bool)
                                           {
                                               if (command.order_id == 1) throw std::runtime_error("wal_write_failed");
                                           });
        sim::OrderCommand first;
        first.order_id = 1;
        bool failed = false;
        try
        {
            (void)hook_pipeline.submit_order(first);
        }
        catch (const std::runtime_error &error)
        {
            failed = std::string(error.what()) == "wal_write_failed";
        }
        assert(failed);
        assert(matched.load() == 0);
        sim::OrderCommand second;
        second.order_id = 2;
        assert(hook_pipeline.submit_order(second).order_id == 2);
        assert(matched.load() == 1);
    }

    // ── 撤单路径 ────────────────────────────────────────────────────
    {
        sim::PipelineSettings cancel_settings;
        cancel_settings.ring_buffer_size = 64;
        cancel_settings.producer_type = sim::ProducerType::multi;
        std::atomic<sim::OrderId> cancelled_order{0};
        std::atomic<sim::UserId> cancelled_uid{0};
        sim::CommandPipeline cancel_pipeline(cancel_settings,
                                             [](const sim::OrderCommand &command)
                                             {
                                                 sim::ExecutionReport report;
                                                 report.order_id = command.order_id;
                                                 report.accepted = true;
                                                 return report;
                                             },
                                             [](sim::UserId, sim::OrderId order_id, sim::SymbolId)
                                             {
                                                 sim::CancelReport report;
                                                 report.order_id = order_id;
                                                 report.result_code = sim::ResultCode::success;
                                                 report.accepted = true;
                                                 return report;
                                             },
                                             {},
                                             [&cancelled_order, &cancelled_uid](sim::UserId uid, sim::OrderId order_id, sim::SymbolId, const sim::CancelReport &report)
                                             {
                                                 cancelled_uid.store(uid);
                                                 cancelled_order.store(order_id);
                                                 assert(report.accepted);
                                             });
        const auto cancel = cancel_pipeline.submit_cancel(10001, 777, 600000);
        assert(cancel.accepted);
        assert(cancel.order_id == 777);
        for (int attempt = 0; attempt < 200 && cancelled_order.load() == 0; ++attempt)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        assert(cancelled_uid.load() == 10001);
        assert(cancelled_order.load() == 777);
    }

    // ── 日志过滤 ────────────────────────────────────────────────────
    std::ostringstream captured_logs;
    auto *original_log_buffer = std::clog.rdbuf(captured_logs.rdbuf());
    sim::configure_logging("info", "sim=warn,sim.gateway.sse=debug");
    sim::log_message("info", "filtered application info");
    sim::log_message("info", "gateway info", "sim.gateway.sse");
    std::clog.rdbuf(original_log_buffer);
    assert(captured_logs.str().find("filtered application info") == std::string::npos);
    assert(captured_logs.str().find("gateway info") != std::string::npos);

    captured_logs.str({});
    captured_logs.clear();
    original_log_buffer = std::clog.rdbuf(captured_logs.rdbuf());
    sim::configure_logging("info", "invalid-directive=invalid-level");
    sim::log_message("info", "configured fallback");
    std::clog.rdbuf(original_log_buffer);
    assert(captured_logs.str().find("configured fallback") != std::string::npos);
    sim::configure_logging("info", nullptr);

    std::cout << "all core tests passed\n";
    return 0;
}
