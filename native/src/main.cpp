#include "sim/base_info.hpp"
#include "sim/core_await.hpp"
#include "sim/errors.hpp"
#include "sim/gateway.hpp"
#include "sim/http_server.hpp"
#include "sim/matching_core.hpp"
#include "sim/pipeline.hpp"
#include "sim/runtime.hpp"
#include "sim/wal.hpp"
#include "toml.hpp"

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <deque>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#endif

namespace
{

    // ── 数值工具 ─────────────────────────────────────────────────────
    //
    // 结算公式里的乘法可能超出 int64 范围。C++ 的有符号溢出是未定义行为，
    // 这里统一走无符号运算再转回来，得到标准定义的模 2^64 回绕结果。

    std::int64_t wrapping_add(std::int64_t left, std::int64_t right)
    {
        return static_cast<std::int64_t>(static_cast<std::uint64_t>(left) +
                                         static_cast<std::uint64_t>(right));
    }

    std::int64_t wrapping_subtract(std::int64_t left, std::int64_t right)
    {
        return static_cast<std::int64_t>(static_cast<std::uint64_t>(left) -
                                         static_cast<std::uint64_t>(right));
    }

    std::int64_t wrapping_multiply(std::int64_t left, std::int64_t right)
    {
        return static_cast<std::int64_t>(static_cast<std::uint64_t>(left) *
                                         static_cast<std::uint64_t>(right));
    }

    // ── 市场实例状态 ─────────────────────────────────────────────────

    struct Market
    {
        std::string name;
        sim::MatchingCore core;
        std::mutex mutex;
        sim::PipelineSettings core_settings;
        std::unique_ptr<sim::CommandPipeline> pipeline;
        mutable std::mutex audit_mutex;
        std::uint16_t port{};
        struct OrderRecord
        {
            sim::OrderCommand command;
            sim::ResultCode result_code{sim::ResultCode::new_command};
            sim::Size filled_qty{};
            sim::Size leaves_qty{};
            std::string status{"new"};
            std::vector<sim::TradeEvent> trades;
        };
        struct TradeRecord
        {
            std::int64_t timestamp{};
            sim::SymbolId symbol{};
            sim::OrderId taker_order_id{};
            sim::OrderId maker_order_id{};
            sim::Side taker_side{sim::Side::bid};
            sim::Price price{};
            sim::Size size{};
        };
        std::unordered_map<sim::OrderId, OrderRecord> registry;
        std::unordered_set<sim::OrderId> pending_order_ids;
        std::unordered_set<sim::OrderId> pending_cancels;
        std::unordered_map<sim::UserId, std::unordered_map<sim::Currency, std::int64_t>> mirror_balances;
        std::unordered_map<sim::SymbolId, sim::SymbolSpec> symbols;
        std::deque<TradeRecord> trades;
        std::uint64_t orders_total{};
        std::uint64_t trades_total{};
        std::deque<sim::OrderId> registry_order;
        std::unique_ptr<sim::Wal> wal;
        std::string audit_path;
        std::uint16_t gateway_port{};
        bool gateway_enabled{};
        std::string gateway_protocol;
        std::unique_ptr<sim::Gateway> gateway;
        /// 事件循环 HTTP 服务器（单线程多连接，见 sim/http_server.hpp）
        std::unique_ptr<sim::http::Server> http_server;
    };

    /// 单笔命令的在途登记：用于拒绝重复订单号与重复撤单，析构时自动解除登记
    class PendingCommand
    {
    public:
        PendingCommand(Market &market, std::unordered_set<sim::OrderId> &pending,
                       sim::OrderId id, bool place)
            : market_(market), pending_(pending), id_(id)
        {
            std::lock_guard lock(market_.mutex);
            if (place && market_.registry.contains(id_))
                throw sim::DuplicateOrderId{};
            if (!pending_.insert(id_).second)
            {
                if (place)
                    throw sim::DuplicateOrderId{};
                throw sim::CancelInFlight{};
            }
        }

        ~PendingCommand()
        {
            std::lock_guard lock(market_.mutex);
            pending_.erase(id_);
        }

        PendingCommand(const PendingCommand &) = delete;
        PendingCommand &operator=(const PendingCommand &) = delete;

    private:
        Market &market_;
        std::unordered_set<sim::OrderId> &pending_;
        sim::OrderId id_;
    };

    sim::ExecutionReport submit_order(Market &market, const sim::OrderCommand &command)
    {
        const PendingCommand pending(market, market.pending_order_ids, command.order_id, true);
        return market.pipeline->submit_order(command);
    }

    // ── JSON 输出工具 ────────────────────────────────────────────────

    std::string json_escape(const std::string &value)
    {
        std::string out;
        out.reserve(value.size() + 2);
        for (const unsigned char ch : value)
        {
            switch (ch)
            {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (ch >= 0x20)
                    out.push_back(static_cast<char>(ch));
            }
        }
        return out;
    }

    std::string result_code_name(sim::ResultCode code)
    {
        switch (code)
        {
        case sim::ResultCode::success:
            return "Success";
        case sim::ResultCode::auth_invalid_user:
            return "AuthInvalidUser";
        case sim::ResultCode::risk_nsf:
            return "RiskNsf";
        case sim::ResultCode::invalid_symbol:
            return "InvalidSymbol";
        case sim::ResultCode::invalid_reserve_bid_price:
            return "RiskInvalidReserveBidPrice";
        case sim::ResultCode::matching_invalid_order_book_id:
            return "MatchingInvalidOrderBookId";
        case sim::ResultCode::matching_unknown_order_id:
            return "MatchingUnknownOrderId";
        case sim::ResultCode::matching_invalid_order_size:
            return "MatchingInvalidOrderSize";
        case sim::ResultCode::duplicate_order_id:
            return "DuplicateOrderId";
        case sim::ResultCode::user_already_exists:
            return "UserMgmtUserAlreadyExists";
        case sim::ResultCode::unsupported_command:
            return "MatchingUnsupportedCommand";
        default:
            return "New";
        }
    }

    std::int64_t unix_millis()
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    }

    std::string side_name(sim::Side side)
    {
        return side == sim::Side::bid ? "Bid" : "Ask";
    }

    std::string order_status_name(const Market::OrderRecord &record)
    {
        if (record.result_code != sim::ResultCode::success)
            return "rejected";
        if (record.leaves_qty == 0)
            return "filled";
        if (record.filled_qty > 0 || record.status == "partially_filled")
            return "partially_filled";
        return record.status;
    }

    std::string order_type_name(sim::OrderType type)
    {
        switch (type)
        {
        case sim::OrderType::gtc:
            return "GTC";
        case sim::OrderType::ioc:
            return "IOC";
        case sim::OrderType::fok:
            return "FOK";
        case sim::OrderType::fok_budget:
            return "FOK_BUDGET";
        case sim::OrderType::ioc_budget:
            return "IOC_BUDGET";
        case sim::OrderType::post_only:
            return "POST_ONLY";
        case sim::OrderType::stop_limit:
            return "STOP_LIMIT";
        case sim::OrderType::stop_market:
            return "STOP_MARKET";
        case sim::OrderType::iceberg:
            return "ICEBERG";
        case sim::OrderType::day:
            return "DAY";
        case sim::OrderType::gtd:
            return "GTD";
        }
        return "GTC";
    }

    /// GTD 带过期时间，其余是裸字符串
    std::string order_type_json(const sim::OrderCommand &command)
    {
        if (command.type == sim::OrderType::gtd && command.expire_time)
            return "{\"Gtd\":" + std::to_string(*command.expire_time) + '}';
        return '"' + order_type_name(command.type) + '"';
    }

    std::string trade_fills_json(const std::vector<sim::TradeEvent> &trades)
    {
        std::ostringstream json;
        json << '[';
        bool first = true;
        for (const auto &trade : trades)
        {
            if (trade.type != sim::EventType::trade) continue;
            if (!first) json << ',';
            first = false;
            json << "{\"size\":" << trade.size << ",\"price\":" << trade.price
                 << ",\"counterparty_order_id\":" << trade.matched_order_id << '}';
        }
        json << ']';
        return json.str();
    }

    // ── WAL 与审计 ──────────────────────────────────────────────────

    sim::WalEvent make_wal_event(const sim::OrderCommand &command, sim::WalKind kind)
    {
        sim::WalEvent event;
        event.kind = kind;
        event.payload[0] = static_cast<std::int64_t>(command.uid);
        switch (kind)
        {
        case sim::WalKind::add_user:
            break;
        case sim::WalKind::balance:
            event.payload[1] = command.currency;
            event.payload[2] = command.amount;
            event.payload[3] = command.tid;
            break;
        case sim::WalKind::place:
            event.payload[1] = static_cast<std::int64_t>(command.order_id);
            event.payload[2] = command.symbol;
            event.payload[3] = command.price;
            event.payload[4] = command.reserve_price;
            event.payload[5] = command.size;
            event.payload[6] = command.side == sim::Side::bid ? 0 : 1;
            event.payload[7] = static_cast<std::int64_t>(command.type);
            event.payload[8] = command.expire_time.value_or(std::numeric_limits<std::int64_t>::min());
            break;
        case sim::WalKind::cancel:
            event.payload[1] = static_cast<std::int64_t>(command.order_id);
            event.payload[2] = command.symbol;
            break;
        }
        return event;
    }

    sim::OrderCommand order_from_wal(const sim::WalEvent &event)
    {
        sim::OrderCommand command;
        command.uid = static_cast<sim::UserId>(event.payload[0]);
        if (event.kind == sim::WalKind::place)
        {
            command.order_id = static_cast<sim::OrderId>(event.payload[1]);
            command.symbol = static_cast<sim::SymbolId>(event.payload[2]);
            command.price = event.payload[3];
            command.reserve_price = event.payload[4];
            command.size = event.payload[5];
            command.side = event.payload[6] == 0 ? sim::Side::bid : sim::Side::ask;
            command.type = static_cast<sim::OrderType>(event.payload[7]);
            if (command.type == sim::OrderType::gtd &&
                event.payload[8] != std::numeric_limits<std::int64_t>::min())
                command.expire_time = event.payload[8];
        }
        else if (event.kind == sim::WalKind::cancel)
        {
            command.order_id = static_cast<sim::OrderId>(event.payload[1]);
            command.symbol = static_cast<sim::SymbolId>(event.payload[2]);
        }
        return command;
    }

    /// WAL 先写后执行：写失败会抛出，由流水线回填给调用方，命令不进入撮合
    void append_wal(Market &market, const sim::OrderCommand &command, sim::WalKind kind)
    {
        if (!market.wal) return;
        market.wal->append(make_wal_event(command, kind));
    }

    void append_audit(const Market &market, const std::string &line)
    {
        if (market.audit_path.empty()) return;
        std::lock_guard lock(market.audit_mutex);
        std::ofstream output(market.audit_path, std::ios::app | std::ios::binary);
        output << line << '\n';
        output.flush();
        if (!output)
            sim::log_message("warn", "审计日志写入失败，本行丢弃", "sim.pipeline");
    }

    // ── 订单结果 → 注册表 / 余额 / 审计 ──────────────────────────────

    void record_place_result(Market &market, const sim::OrderCommand &command,
                             const sim::ExecutionReport &report)
    {
        Market::OrderRecord record;
        record.command = command;
        record.result_code = report.result_code;
        record.leaves_qty = command.size;
        record.status = "rejected";
        if (report.accepted)
        {
            record.status = "new";
            record.trades = report.trades;
            for (const auto &event : report.trades)
            {
                if (event.type != sim::EventType::trade)
                {
                    record.status = "partially_filled";
                    continue;
                }
                record.filled_qty = wrapping_add(record.filled_qty, event.size);
                market.trades.push_back({unix_millis(), command.symbol, command.order_id,
                                         event.matched_order_id, command.side, event.price, event.size});
                ++market.trades_total;
                if (market.trades.size() > 10000) market.trades.pop_front();
                auto maker = market.registry.find(event.matched_order_id);
                if (maker != market.registry.end())
                {
                    maker->second.filled_qty = wrapping_add(maker->second.filled_qty, event.size);
                    maker->second.leaves_qty = std::max<sim::Size>(0,
                        wrapping_subtract(maker->second.command.size, maker->second.filled_qty));
                    maker->second.trades.push_back({sim::EventType::trade, event.size, event.price,
                                                    command.order_id, command.uid, 0});
                    maker->second.status = order_status_name(maker->second);
                }
            }
            record.leaves_qty = std::max<sim::Size>(0, wrapping_subtract(command.size, record.filled_qty));
        }
        record.status = order_status_name(record);

        // 余额镜像：与撮合核心的冻结/结算公式逐项一致，保证两本账不漂移
        const auto spec_it = market.symbols.find(command.symbol);
        if (spec_it != market.symbols.end())
        {
            const auto &spec = spec_it->second;
            auto &taker = market.mirror_balances[command.uid];
            if (report.accepted)
            {
                const auto debit = command.side == sim::Side::ask ? spec.base_currency : spec.quote_currency;
                const auto reserve = command.type == sim::OrderType::fok_budget ||
                                     command.type == sim::OrderType::ioc_budget
                                         ? command.price
                                         : command.reserve_price;
                const auto hold = command.side == sim::Side::ask
                                      ? wrapping_multiply(command.size, spec.base_scale_k)
                                      : wrapping_add(wrapping_multiply(wrapping_multiply(command.size, reserve),
                                                                       spec.quote_scale_k),
                                                     wrapping_multiply(command.size, spec.taker_fee));
                taker[debit] = wrapping_subtract(taker[debit], hold);
            }
            for (const auto &event : report.trades)
            {
                if (event.type == sim::EventType::trade)
                {
                    if (command.side == sim::Side::ask)
                    {
                        taker[spec.quote_currency] = wrapping_add(taker[spec.quote_currency],
                            wrapping_subtract(wrapping_multiply(wrapping_multiply(event.size, event.price),
                                                                spec.quote_scale_k),
                                              wrapping_multiply(event.size, spec.taker_fee)));
                        auto &maker = market.mirror_balances[event.matched_order_uid];
                        maker[spec.quote_currency] = wrapping_add(maker[spec.quote_currency],
                            wrapping_multiply(wrapping_multiply(event.size,
                                                                wrapping_subtract(event.bidder_hold_price, event.price)),
                                              spec.quote_scale_k));
                        maker[spec.base_currency] = wrapping_add(maker[spec.base_currency],
                                                                 wrapping_multiply(event.size, spec.base_scale_k));
                    }
                    else
                    {
                        taker[spec.quote_currency] = wrapping_add(taker[spec.quote_currency],
                            wrapping_multiply(wrapping_multiply(event.size,
                                                                wrapping_subtract(event.bidder_hold_price, event.price)),
                                              spec.quote_scale_k));
                        taker[spec.base_currency] = wrapping_add(taker[spec.base_currency],
                                                                 wrapping_multiply(event.size, spec.base_scale_k));
                        auto &maker = market.mirror_balances[event.matched_order_uid][spec.quote_currency];
                        maker = wrapping_add(maker, wrapping_subtract(
                            wrapping_multiply(wrapping_multiply(event.size, event.price), spec.quote_scale_k),
                            wrapping_multiply(event.size, spec.maker_fee)));
                    }
                }
                else if (command.side == sim::Side::ask)
                {
                    taker[spec.base_currency] = wrapping_add(taker[spec.base_currency],
                                                             wrapping_multiply(event.size, spec.base_scale_k));
                }
                else
                {
                    // 拒绝/减少事件：按事件里的冻结价全额解冻剩余量（含手续费）
                    taker[spec.quote_currency] = wrapping_add(taker[spec.quote_currency],
                        wrapping_add(wrapping_multiply(wrapping_multiply(event.size, event.bidder_hold_price),
                                                       spec.quote_scale_k),
                                     wrapping_multiply(event.size, spec.taker_fee)));
                }
            }
        }

        market.registry.insert_or_assign(command.order_id, std::move(record));
        market.registry_order.push_back(command.order_id);
        while (market.registry_order.size() > 100000)
        {
            if (market.registry_order.front() != command.order_id)
                market.registry.erase(market.registry_order.front());
            market.registry_order.pop_front();
        }
        ++market.orders_total;

        const auto &stored = market.registry.at(command.order_id);
        std::ostringstream audit;
        audit << "{\"ts\":" << unix_millis() << ",\"kind\":\"place\",\"order_id\":"
              << command.order_id << ",\"uid\":" << command.uid << ",\"symbol\":" << command.symbol
              << ",\"result_code\":\"" << result_code_name(report.result_code)
              << "\",\"status\":\"" << order_status_name(stored) << "\",\"filled_qty\":"
              << stored.filled_qty << ",\"leaves_qty\":" << stored.leaves_qty
              << ",\"action\":\"" << side_name(command.side) << "\",\"order_type\":"
              << order_type_json(command) << ",\"price\":" << command.price
              << ",\"size\":" << command.size << ",\"trades\":" << trade_fills_json(stored.trades) << '}';
        append_audit(market, audit.str());
    }

    void process_order_result(Market &market, const sim::OrderCommand &command,
                              const sim::ExecutionReport &report)
    {
        std::lock_guard lock(market.mutex);
        record_place_result(market, command, report);
    }

    void process_cancel_result(Market &market, sim::UserId uid, sim::OrderId order_id,
                               sim::SymbolId symbol, const sim::CancelReport &report)
    {
        if (!report.accepted) return;
        std::lock_guard lock(market.mutex);
        const auto record = market.registry.find(order_id);
        if (record == market.registry.end()) return;
        const auto spec = market.symbols.find(symbol);
        if (spec == market.symbols.end()) return;
        const auto &command = record->second.command;
        const auto remaining = record->second.leaves_qty;
        const auto reserve = command.type == sim::OrderType::fok_budget ||
                             command.type == sim::OrderType::ioc_budget
                                 ? command.price
                                 : command.reserve_price;
        const auto currency = command.side == sim::Side::ask
                                  ? spec->second.base_currency
                                  : spec->second.quote_currency;
        // 撤单全额解冻：卖方退剩余商品，买方退剩余本金 + 手续费
        const auto refund = command.side == sim::Side::ask
                                ? wrapping_multiply(remaining, spec->second.base_scale_k)
                                : wrapping_add(wrapping_multiply(wrapping_multiply(remaining, reserve),
                                                                 spec->second.quote_scale_k),
                                               wrapping_multiply(remaining, spec->second.taker_fee));
        market.mirror_balances[command.uid][currency] =
            wrapping_add(market.mirror_balances[command.uid][currency], refund);
        record->second.leaves_qty = 0;
        record->second.status = "filled";
        append_audit(market, "{\"ts\":" + std::to_string(unix_millis()) +
                                 ",\"kind\":\"cancel\",\"order_id\":" + std::to_string(order_id) +
                                 ",\"uid\":" + std::to_string(uid) +
                                 ",\"symbol\":" + std::to_string(symbol) +
                                 ",\"result_code\":\"Success\",\"leaves_before\":" +
                                 std::to_string(remaining) + ",\"refund\":" + std::to_string(refund) + "}");
    }

    std::string order_record_json(const Market::OrderRecord &record)
    {
        const auto &command = record.command;
        std::ostringstream json;
        json << "{\"order_id\":" << command.order_id << ",\"uid\":" << command.uid
             << ",\"symbol\":" << command.symbol << ",\"action\":\"" << side_name(command.side)
             << "\",\"order_type\":" << order_type_json(command);
        const auto reserve_price = command.type == sim::OrderType::fok_budget ||
                                   command.type == sim::OrderType::ioc_budget
                                       ? command.price
                                       : command.reserve_price;
        json << ",\"price\":" << command.price << ",\"reserve_price\":" << reserve_price
             << ",\"size\":" << command.size << ",\"filled_qty\":" << record.filled_qty
             << ",\"leaves_qty\":" << record.leaves_qty << ",\"status\":\""
             << order_status_name(record) << "\",\"result_code\":\""
             << result_code_name(record.result_code) << "\",\"trades\":"
             << trade_fills_json(record.trades) << '}';
        return json.str();
    }

    // ── JSON 解析 ───────────────────────────────────────────────────
    //
    // 只用一层薄解析：把顶层对象的成员读成 "原文 + 类别"，具体字段的取值与校验由
    // 各 handler 自己做。不引入第三方 JSON 库，也不需要区分"语法错"与"字段错"以外的东西。

    struct JsonField
    {
        enum class Kind
        {
            null_value,
            boolean,
            number,
            string,
            object,
            array
        } kind{Kind::null_value};
        std::string value;
    };

    class JsonObjectReader
    {
    public:
        explicit JsonObjectReader(std::string_view text) : text_(text) {}

        /// 解析顶层对象；语法不合法返回 false
        bool parse(std::unordered_map<std::string, JsonField> &fields)
        {
            skip_space();
            if (!consume('{')) return false;
            skip_space();
            if (consume('}')) return finish();
            while (true)
            {
                std::string key;
                JsonField field{};
                if (!parse_string(key)) return false;
                skip_space();
                if (!consume(':')) return false;
                skip_space();
                if (!parse_value(field, 1)) return false;
                fields.insert_or_assign(std::move(key), std::move(field));
                skip_space();
                if (consume('}')) return finish();
                if (!consume(',')) return false;
                skip_space();
            }
        }

    private:
        bool finish()
        {
            skip_space();
            return position_ == text_.size();
        }

        void skip_space()
        {
            while (position_ < text_.size() && (text_[position_] == ' ' || text_[position_] == '\t' ||
                                                text_[position_] == '\r' || text_[position_] == '\n'))
                ++position_;
        }

        bool consume(char expected)
        {
            if (position_ >= text_.size() || text_[position_] != expected) return false;
            ++position_;
            return true;
        }

        bool parse_string(std::string &output)
        {
            if (!consume('"')) return false;
            while (position_ < text_.size())
            {
                const auto ch = static_cast<unsigned char>(text_[position_++]);
                if (ch == '"') return true;
                if (ch < 0x20) return false;
                if (ch != '\\')
                {
                    output.push_back(static_cast<char>(ch));
                    continue;
                }
                if (position_ >= text_.size()) return false;
                const char escaped = text_[position_++];
                switch (escaped)
                {
                case '"':
                    output.push_back('"');
                    break;
                case '\\':
                    output.push_back('\\');
                    break;
                case '/':
                    output.push_back('/');
                    break;
                case 'b':
                    output.push_back('\b');
                    break;
                case 'f':
                    output.push_back('\f');
                    break;
                case 'n':
                    output.push_back('\n');
                    break;
                case 'r':
                    output.push_back('\r');
                    break;
                case 't':
                    output.push_back('\t');
                    break;
                case 'u':
                {
                    if (position_ + 4 > text_.size()) return false;
                    unsigned int codepoint = 0;
                    for (int index = 0; index < 4; ++index)
                    {
                        const char digit = text_[position_++];
                        codepoint <<= 4;
                        if (digit >= '0' && digit <= '9')
                            codepoint |= static_cast<unsigned>(digit - '0');
                        else if (digit >= 'a' && digit <= 'f')
                            codepoint |= static_cast<unsigned>(digit - 'a' + 10);
                        else if (digit >= 'A' && digit <= 'F')
                            codepoint |= static_cast<unsigned>(digit - 'A' + 10);
                        else
                            return false;
                    }
                    if (codepoint <= 0x7f)
                        output.push_back(static_cast<char>(codepoint));
                    else if (codepoint <= 0x7ff)
                    {
                        output.push_back(static_cast<char>(0xc0 | (codepoint >> 6)));
                        output.push_back(static_cast<char>(0x80 | (codepoint & 0x3f)));
                    }
                    else
                    {
                        output.push_back(static_cast<char>(0xe0 | (codepoint >> 12)));
                        output.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3f)));
                        output.push_back(static_cast<char>(0x80 | (codepoint & 0x3f)));
                    }
                    break;
                }
                default:
                    return false;
                }
            }
            return false;
        }

        bool digits()
        {
            const auto start = position_;
            while (position_ < text_.size() &&
                   std::isdigit(static_cast<unsigned char>(text_[position_])))
                ++position_;
            return position_ != start;
        }

        /// 嵌套对象/数组只需要跳过，不需要保留内容
        bool parse_value(JsonField &field, std::size_t depth)
        {
            if (depth > 64 || position_ >= text_.size()) return false;
            const char current = text_[position_];
            if (current == '"')
            {
                field.kind = JsonField::Kind::string;
                return parse_string(field.value);
            }
            if (current == '{' || current == '[')
            {
                const char close = current == '{' ? '}' : ']';
                field.kind = current == '{' ? JsonField::Kind::object : JsonField::Kind::array;
                ++position_;
                skip_space();
                if (consume(close)) return true;
                while (true)
                {
                    if (current == '{')
                    {
                        std::string ignored_key;
                        if (!parse_string(ignored_key)) return false;
                        skip_space();
                        if (!consume(':')) return false;
                    }
                    skip_space();
                    JsonField ignored{};
                    if (!parse_value(ignored, depth + 1)) return false;
                    skip_space();
                    if (consume(close)) return true;
                    if (!consume(',')) return false;
                    skip_space();
                }
            }
            if (text_.substr(position_, 4) == "null")
            {
                position_ += 4;
                field.kind = JsonField::Kind::null_value;
                return true;
            }
            if (text_.substr(position_, 4) == "true" || text_.substr(position_, 5) == "false")
            {
                const auto length = text_[position_] == 't' ? 4 : 5;
                field.value = std::string(text_.substr(position_, static_cast<std::size_t>(length)));
                position_ += static_cast<std::size_t>(length);
                field.kind = JsonField::Kind::boolean;
                return true;
            }
            const auto start = position_;
            consume('-');
            if (consume('0'))
            {
                if (position_ < text_.size() && std::isdigit(static_cast<unsigned char>(text_[position_])))
                    return false;
            }
            else if (!digits())
            {
                return false;
            }
            if (consume('.'))
            {
                if (!digits()) return false;
            }
            if (consume('e') || consume('E'))
            {
                if (!consume('+')) consume('-');
                if (!digits()) return false;
            }
            field.kind = JsonField::Kind::number;
            field.value = std::string(text_.substr(start, position_ - start));
            return !field.value.empty();
        }

        std::string_view text_;
        std::size_t position_{};
    };

    const JsonField *json_field(const std::unordered_map<std::string, JsonField> &fields,
                                const std::string &key)
    {
        const auto found = fields.find(key);
        return found == fields.end() ? nullptr : &found->second;
    }

    /// 必须是"纯整数"形式的 number：小数、指数、超范围一律返回 nullopt
    template <typename T>
    std::optional<T> json_integer(const std::unordered_map<std::string, JsonField> &fields,
                                  const std::string &key)
    {
        const auto *field = json_field(fields, key);
        if (field == nullptr || field->kind != JsonField::Kind::number ||
            field->value.find_first_of(".eE") != std::string::npos)
            return std::nullopt;
        T result{};
        const auto parsed = std::from_chars(field->value.data(),
                                            field->value.data() + field->value.size(), result);
        if (parsed.ec != std::errc{} || parsed.ptr != field->value.data() + field->value.size())
            return std::nullopt;
        return result;
    }

    std::optional<std::string> json_string(const std::unordered_map<std::string, JsonField> &fields,
                                           const std::string &key)
    {
        const auto *field = json_field(fields, key);
        if (field == nullptr || field->kind != JsonField::Kind::string) return std::nullopt;
        return field->value;
    }

    std::optional<std::string> url_decode(std::string_view encoded, bool plus_as_space)
    {
        std::string decoded;
        decoded.reserve(encoded.size());
        auto hex_value = [](char ch) -> int
        {
            if (ch >= '0' && ch <= '9') return ch - '0';
            if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
            if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
            return -1;
        };
        for (std::size_t index = 0; index < encoded.size(); ++index)
        {
            if (encoded[index] == '%')
            {
                if (index + 2 >= encoded.size()) return std::nullopt;
                const int high = hex_value(encoded[index + 1]);
                const int low = hex_value(encoded[index + 2]);
                if (high < 0 || low < 0) return std::nullopt;
                decoded.push_back(static_cast<char>((high << 4) | low));
                index += 2;
            }
            else if (encoded[index] == '+' && plus_as_space)
            {
                decoded.push_back(' ');
            }
            else
            {
                decoded.push_back(encoded[index]);
            }
        }
        return decoded;
    }

    template <typename T>
    bool parse_decimal(std::string_view text, T &value)
    {
        if (!text.empty() && text.front() == '+') text.remove_prefix(1);
        if (text.empty()) return false;
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
        return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
    }

    // ── HTTP 响应构造 ───────────────────────────────────────────────

    using HttpResult = std::pair<int, std::string>;

    HttpResult error_response(int status, const std::string &code)
    {
        return {status, "{\"error\":\"" + code + "\"}"};
    }

    /// 字段级错误统一走 422，带上出错的字段名与规则，便于客户端定位
    HttpResult field_error(const std::string &field, const std::string &rule)
    {
        return {422, "{\"error\":\"invalid_field\",\"field\":\"" + json_escape(field) +
                         "\",\"rule\":\"" + json_escape(rule) + "\"}"};
    }

    // ── TOML 配置 ───────────────────────────────────────────────────

    void flatten_toml(const toml::node &node, const std::string &prefix,
                      std::unordered_map<std::string, std::string> &values)
    {
        if (const auto *table = node.as_table())
        {
            for (const auto &[key, child] : *table)
            {
                const auto full_key = prefix.empty() ? std::string(key.str())
                                                     : prefix + "." + std::string(key.str());
                flatten_toml(child, full_key, values);
            }
            return;
        }
        std::ostringstream value;
        if (const auto *string_value = node.as_string())
            value << string_value->get();
        else
            value << toml::toml_formatter(node);
        values.insert_or_assign(prefix, value.str());
    }

    const toml::table &require_table(const toml::table &parent, std::string_view key,
                                     std::string_view full_key, bool required = false)
    {
        const auto *node = parent.get(key);
        if (node == nullptr)
        {
            if (required) throw std::runtime_error("配置缺少表: " + std::string(full_key));
            static const toml::table empty;
            return empty;
        }
        const auto *table = node->as_table();
        if (table == nullptr) throw std::runtime_error("配置项必须是表: " + std::string(full_key));
        return *table;
    }

    void validate_string_field(const toml::table &table, std::string_view key,
                               std::string_view full_key, bool required = false)
    {
        const auto *node = table.get(key);
        if (node == nullptr)
        {
            if (required) throw std::runtime_error("配置缺少项: " + std::string(full_key));
            return;
        }
        if (node->as_string() == nullptr)
            throw std::runtime_error("配置项必须是字符串: " + std::string(full_key));
    }

    void validate_integer_field(const toml::table &table, std::string_view key,
                                std::string_view full_key, std::int64_t minimum,
                                std::int64_t maximum, bool required = false)
    {
        const auto *node = table.get(key);
        if (node == nullptr)
        {
            if (required) throw std::runtime_error("配置缺少项: " + std::string(full_key));
            return;
        }
        const auto *integer = node->as_integer();
        if (integer == nullptr || integer->get() < minimum || integer->get() > maximum)
            throw std::runtime_error("配置整数项类型或范围非法: " + std::string(full_key));
    }

    void validate_config_schema(const toml::table &root)
    {
        const auto &logging = require_table(root, "logging", "logging");
        validate_string_field(logging, "level", "logging.level");

        // 事件循环线程数（可选）：HTTP 接入层固定只占这么多个核，与连接数无关
        const auto &server = require_table(root, "server", "server");
        validate_integer_field(server, "io_threads", "server.io_threads", 1, 16);

        for (const auto *exchange_name : {"sse", "szse"})
        {
            const std::string exchange(exchange_name);
            const auto &exchange_table = require_table(root, exchange, exchange, true);
            const auto *enabled_node = exchange_table.get("enabled");
            if (enabled_node != nullptr && enabled_node->as_boolean() == nullptr)
                throw std::runtime_error("配置项必须是布尔值: " + exchange + ".enabled");
            validate_integer_field(exchange_table, "server_port", exchange + ".server_port", 0, 65535, true);
            validate_integer_field(exchange_table, "gateway_port", exchange + ".gateway_port", 0, 65535);
            validate_string_field(exchange_table, "gateway_protocol", exchange + ".gateway_protocol");

            const auto &matcher = require_table(exchange_table, "matcher", exchange + ".matcher", true);
            validate_string_field(matcher, "symbol_info_path", exchange + ".matcher.symbol_info_path", true);
            validate_string_field(matcher, "account_info_path", exchange + ".matcher.account_info_path", true);
            const auto &core = require_table(matcher, "core", exchange + ".matcher.core");
            for (const auto *key : {"ring_buffer_size", "matching_engines_num", "risk_engines_num"})
                validate_integer_field(core, key, exchange + ".matcher.core." + key, 0,
                                       std::numeric_limits<std::int64_t>::max());
            validate_string_field(core, "producer_type", exchange + ".matcher.core.producer_type");
            validate_string_field(core, "wait_strategy", exchange + ".matcher.core.wait_strategy");

            const auto &persistence = require_table(matcher, "persistence", exchange + ".matcher.persistence");
            validate_string_field(persistence, "wal_path", exchange + ".matcher.persistence.wal_path");
            validate_string_field(persistence, "orders_log_path", exchange + ".matcher.persistence.orders_log_path");
        }
    }

    std::unordered_map<std::string, std::string> parse_config(const std::string &path)
    {
        toml::table document;
        try
        {
            document = toml::parse_file(path);
        }
        catch (const toml::parse_error &error)
        {
            throw std::runtime_error("解析 TOML 配置失败: " + std::string(error.description()));
        }
        validate_config_schema(document);
        std::unordered_map<std::string, std::string> values;
        flatten_toml(document, {}, values);
        return values;
    }

    std::string config_value(const std::unordered_map<std::string, std::string> &config,
                             const std::string &key, const std::string &fallback = {})
    {
        const auto value = config.find(key);
        return value == config.end() ? fallback : value->second;
    }

    bool has_json_content_type(std::string value)
    {
        std::transform(value.begin(), value.end(), value.begin(),
                       [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        const auto separator = value.find(';');
        value.resize(separator == std::string::npos ? value.size() : separator);
        const auto first = value.find_first_not_of(" \t");
        const auto last = value.find_last_not_of(" \t");
        if (first == std::string::npos) return false;
        value = value.substr(first, last - first + 1);
        if (value == "application/json") return true;
        constexpr std::string_view json_suffix = "+json";
        const auto slash = value.find('/');
        return slash != std::string::npos && value.substr(0, slash) == "application" &&
               value.size() > slash + 1 + json_suffix.size() &&
               value.compare(value.size() - json_suffix.size(), json_suffix.size(), json_suffix) == 0;
    }

    // ── HTTP 路由 ───────────────────────────────────────────────────

    /// 解析 action：接受字符串 "1"/"2"（协议惯例）或数字 1/2
    std::optional<sim::Side> parse_action(const std::unordered_map<std::string, JsonField> &fields)
    {
        const auto *field = json_field(fields, "action");
        if (field == nullptr) return std::nullopt;
        if (field->kind == JsonField::Kind::string)
        {
            if (field->value == "1") return sim::Side::bid;
            if (field->value == "2") return sim::Side::ask;
            return std::nullopt;
        }
        if (field->kind == JsonField::Kind::number)
        {
            const auto number = json_integer<int>(fields, "action");
            if (!number) return std::nullopt;
            if (*number == 1) return sim::Side::bid;
            if (*number == 2) return sim::Side::ask;
        }
        return std::nullopt;
    }

    /// 订单类型严格匹配（不做去空白/大小写归一）：GTD 需要 "GTD:<unix 秒>"
    std::optional<sim::OrderType> parse_order_type(const std::string &value)
    {
        if (value == "GTC") return sim::OrderType::gtc;
        if (value == "IOC") return sim::OrderType::ioc;
        if (value == "FOK") return sim::OrderType::fok;
        if (value == "FOK_BUDGET") return sim::OrderType::fok_budget;
        if (value == "IOC_BUDGET") return sim::OrderType::ioc_budget;
        if (value == "POST_ONLY") return sim::OrderType::post_only;
        if (value == "DAY") return sim::OrderType::day;
        if (value.rfind("GTD:", 0) == 0)
        {
            std::int64_t expiry{};
            if (!parse_decimal(std::string_view(value).substr(4), expiry)) return std::nullopt;
            return sim::OrderType::gtd;
        }
        return std::nullopt;
    }

    /// 需要进撮合核心的那部分工作：路由阶段只登记，不在事件循环线程上等结果
    struct CoreTask
    {
        enum class Kind
        {
            none,
            place,
            cancel,
        } kind{Kind::none};
        sim::OrderCommand command;
    };

    /// 异步阶段：把 core 的结果拼成应答
    std::string place_response_json(const sim::ExecutionReport &report)
    {
        std::ostringstream json;
        json << "{\"order_id\":" << report.order_id
             << ",\"result_code\":\"" << result_code_name(report.result_code)
             << "\",\"accepted\":" << (report.accepted ? "true" : "false")
             << ",\"leaves_qty\":" << report.leaves_qty << ",\"trades\":"
             << trade_fills_json(report.trades) << '}';
        return json.str();
    }

    std::string cancel_response_json(Market &market, const sim::CancelReport &report)
    {
        std::lock_guard lock(market.mutex);
        const auto record = market.registry.find(report.order_id);
        std::ostringstream json;
        json << "{\"order_id\":" << report.order_id
             << ",\"result_code\":\"" << result_code_name(report.result_code)
             << "\",\"accepted\":" << (report.accepted ? "true" : "false")
             << ",\"status\":";
        if (record != market.registry.end())
            json << '"' << order_status_name(record->second) << '"';
        else
            json << "null";
        json << ",\"leaves_qty\":";
        if (record != market.registry.end())
            json << record->second.leaves_qty;
        else
            json << "null";
        json << '}';
        return json.str();
    }

    /// 同步路由：解析、校验、只读查询。需要撮合的两条路径把命令写进 core 后返回
    /// status=0，由调用方在协程里 co_await 之后再拼应答——事件循环线程绝不等撮合。
    HttpResult route_request(Market &market, const sim::http::Request &request, CoreTask &core)
    {
        const auto &target = request.target;
        auto method = std::string_view(request.method);
        if (method == "HEAD") method = "GET";
        const auto query_separator = target.find('?');
        const auto path = target.substr(0, query_separator);
        const auto query = query_separator == std::string::npos
                               ? std::string{}
                               : target.substr(query_separator + 1);
        const auto &body = request.body;
        std::unordered_map<std::string, JsonField> fields;
        const bool has_body_fields = method == "POST" && (path == "/place" || path == "/cancel");
        JsonObjectReader json_reader(body);
        if (has_body_fields &&
            !has_json_content_type(std::string(request.header("content-type"))))
            return error_response(415, "unsupported_media_type");
        if (has_body_fields && !json_reader.parse(fields))
            return {400, "{\"error\":\"invalid_json\",\"detail\":\"" +
                             json_escape(body.substr(0, 64)) + "\"}"};

        if (method == "GET" && path == "/health")
        {
            if (!market.pipeline || !market.pipeline->available())
                return error_response(503, "core_unavailable");
            return {200, "{\"status\":\"ok\",\"exchange\":\"" + market.name + "\"}"};
        }

        if (method == "POST" && path == "/place")
        {
            const auto order_id = json_integer<sim::OrderId>(fields, "order_id");
            const auto uid = json_integer<sim::UserId>(fields, "user_id");
            const auto symbol = json_integer<sim::SymbolId>(fields, "symbol");
            const auto price = json_integer<sim::Price>(fields, "price");
            const auto size = json_integer<sim::Size>(fields, "size");
            const auto order_type = json_string(fields, "order_type");
            if (!order_id) return field_error("order_id", "required_integer");
            if (!uid) return field_error("user_id", "required_integer");
            if (!symbol) return field_error("symbol", "required_integer");
            if (!price) return field_error("price", "required_integer");
            if (!size) return field_error("size", "required_integer");
            if (!order_type) return field_error("order_type", "required_string");
            if (*order_id == 0) return field_error("order_id", "min");
            if (*uid == 0) return field_error("user_id", "min");
            if (*symbol <= 0) return field_error("symbol", "min");
            if (*price <= 0) return field_error("price", "min");
            if (*size <= 0) return field_error("size", "min");

            const auto side = parse_action(fields);
            if (!side) return field_error("action", "enum_1_or_2");
            const auto type = parse_order_type(*order_type);
            if (!type) return field_error("order_type", "enum");

            // reserve_price：缺省/null 表示按委托价冻结；显式给值时必须能放进 int64
            std::optional<std::int64_t> requested_reserve;
            const auto *reserve_field = json_field(fields, "reserve_price");
            if (reserve_field != nullptr && reserve_field->kind != JsonField::Kind::null_value)
            {
                const auto parsed = json_integer<std::uint64_t>(fields, "reserve_price");
                if (!parsed) return field_error("reserve_price", "required_integer");
                if (*parsed > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))
                    return field_error("reserve_price", "max");
                requested_reserve = static_cast<std::int64_t>(*parsed);
            }

            sim::OrderCommand command;
            command.order_id = *order_id;
            command.uid = *uid;
            command.symbol = *symbol;
            command.price = *price;
            command.size = *size;
            command.side = *side;
            command.type = *type;
            if (command.type == sim::OrderType::gtd)
            {
                std::int64_t expiry{};
                parse_decimal(std::string_view(*order_type).substr(4), expiry);
                command.expire_time = expiry;
            }
            if (requested_reserve && *requested_reserve > 0 && command.side == sim::Side::bid &&
                *requested_reserve < command.price)
                return field_error("reserve_price", "min_price");

            command.reserve_price = requested_reserve.value_or(command.price);

            core.kind = CoreTask::Kind::place;
            core.command = command;
            return {0, {}};
        }

        if (method == "POST" && path == "/cancel")
        {
            const auto order_id = json_integer<sim::OrderId>(fields, "order_id");
            const auto uid = json_integer<sim::UserId>(fields, "user_id");
            if (!order_id) return field_error("order_id", "required_integer");
            if (!uid) return field_error("user_id", "required_integer");
            if (*order_id == 0) return field_error("order_id", "min");
            if (*uid == 0) return field_error("user_id", "min");
            sim::SymbolId cancel_symbol{};
            {
                std::lock_guard lock(market.mutex);
                const auto record = market.registry.find(*order_id);
                if (record == market.registry.end()) return error_response(404, "order_not_found");
                cancel_symbol = record->second.command.symbol;
            }
            core.kind = CoreTask::Kind::cancel;
            core.command.uid = *uid;
            core.command.order_id = *order_id;
            core.command.symbol = cancel_symbol;
            return {0, {}};
        }

        if (method == "GET" && path.rfind("/orders/", 0) == 0)
        {
            sim::OrderId order_id{};
            const auto decoded = url_decode(std::string_view(path).substr(8), false);
            if (!decoded) return {400, "{\"error\":\"invalid_path\"}"};
            if (!parse_decimal(*decoded, order_id)) return {400, "{\"error\":\"invalid_path\"}"};
            std::lock_guard lock(market.mutex);
            const auto record = market.registry.find(order_id);
            if (record == market.registry.end()) return error_response(404, "order_not_found");
            return {200, order_record_json(record->second)};
        }

        if (method == "GET" && path == "/trades")
        {
            std::optional<sim::SymbolId> symbol;
            std::size_t limit = 100;
            if (!query.empty())
            {
                std::istringstream params(query);
                std::string parameter;
                bool symbol_seen = false;
                bool limit_seen = false;
                while (std::getline(params, parameter, '&'))
                {
                    const auto equals = parameter.find('=');
                    const auto raw_key = parameter.substr(0, equals);
                    const auto raw_value = equals == std::string::npos
                                               ? std::string_view{}
                                               : std::string_view(parameter).substr(equals + 1);
                    const auto decoded_key = url_decode(raw_key, true);
                    const auto decoded_value = url_decode(raw_value, true);
                    if (!decoded_key || !decoded_value) return {400, "{\"error\":\"invalid_query\"}"};
                    const auto &key = *decoded_key;
                    const auto &value = *decoded_value;
                    if (key == "symbol")
                    {
                        if (symbol_seen) return {400, "{\"error\":\"duplicate_query_field\"}"};
                        symbol_seen = true;
                        sim::SymbolId parsed_symbol{};
                        if (!parse_decimal(value, parsed_symbol))
                            return {400, "{\"error\":\"invalid_query\"}"};
                        symbol = parsed_symbol;
                    }
                    else if (key == "limit")
                    {
                        if (limit_seen) return {400, "{\"error\":\"duplicate_query_field\"}"};
                        limit_seen = true;
                        std::size_t parsed_limit{};
                        if (!parse_decimal(value, parsed_limit))
                            return {400, "{\"error\":\"invalid_query\"}"};
                        limit = std::min<std::size_t>(parsed_limit, 1000);
                    }
                }
            }
            std::lock_guard lock(market.mutex);
            std::vector<const Market::TradeRecord *> filtered;
            for (const auto &trade : market.trades)
            {
                if (symbol && trade.symbol != *symbol) continue;
                filtered.push_back(&trade);
            }
            const auto begin = filtered.size() > limit ? filtered.size() - limit : 0;
            std::ostringstream json;
            json << '[';
            bool first = true;
            for (std::size_t index = begin; index < filtered.size(); ++index)
            {
                const auto &trade = *filtered[index];
                if (!first) json << ',';
                first = false;
                json << "{\"ts\":" << trade.timestamp << ",\"symbol\":" << trade.symbol
                     << ",\"taker_order_id\":" << trade.taker_order_id
                     << ",\"maker_order_id\":" << trade.maker_order_id
                     << ",\"taker_side\":\"" << side_name(trade.taker_side)
                     << "\",\"price\":" << trade.price << ",\"size\":" << trade.size << '}';
            }
            json << ']';
            return {200, json.str()};
        }

        if (method == "GET" && path == "/admin/state")
        {
            std::lock_guard lock(market.mutex);
            std::map<sim::Currency, std::int64_t> sums;
            for (const auto &[uid, balances] : market.mirror_balances)
                for (const auto &[currency, amount] : balances)
                    sums[currency] = wrapping_add(sums[currency], amount);
            std::ostringstream json;
            json << "{\"orders_total\":" << market.orders_total << ",\"trades_total\":"
                 << market.trades_total << ",\"registry_size\":" << market.registry.size()
                 << ",\"balance_sums\":{";
            bool first = true;
            for (const auto &[currency, amount] : sums)
            {
                if (!first) json << ',';
                first = false;
                json << '\"' << currency << "\":" << amount;
            }
            json << "}}";
            return {200, json.str()};
        }

        if (method == "GET" && path.rfind("/accounts/", 0) == 0 && path.ends_with("/balances"))
        {
            const auto decoded_uid = url_decode(std::string_view(path).substr(10, path.size() - 19), false);
            if (!decoded_uid) return {400, "{\"error\":\"invalid_path\"}"};
            sim::UserId uid{};
            if (!parse_decimal(*decoded_uid, uid)) return {400, "{\"error\":\"invalid_path\"}"};
            std::lock_guard lock(market.mutex);
            std::map<sim::Currency, std::int64_t> balances;
            const auto found = market.mirror_balances.find(uid);
            if (found != market.mirror_balances.end())
                for (const auto &[currency, amount] : found->second) balances[currency] = amount;
            std::ostringstream json;
            json << '{';
            bool first = true;
            for (const auto &[currency, amount] : balances)
            {
                if (!first) json << ',';
                first = false;
                json << '\"' << currency << "\":" << amount;
            }
            json << '}';
            return {200, json.str()};
        }

        const bool known_path = path == "/place" || path == "/cancel" || path == "/health" ||
                                path == "/trades" || path == "/admin/state" ||
                                path.rfind("/orders/", 0) == 0 ||
                                (path.rfind("/accounts/", 0) == 0 && path.ends_with("/balances"));
        if (known_path) return error_response(405, "method_not_allowed");
        return error_response(404, "not_found");
    }

    /// 把路由结果（同步部分）与撮合结果（异步部分）合成一个 HTTP 应答。
    /// 这里是协程：/place 与 /cancel 会在 co_await 处挂起，把 io 线程让给别的连接。
    asio::awaitable<HttpResult> handle_request(Market &market, const sim::http::Request &request)
    {
        CoreTask task;
        const auto routed = route_request(market, request, task);
        if (routed.first != 0) co_return routed; // status=0 表示"要进撮合"
        try
        {
            if (task.kind == CoreTask::Kind::place)
            {
                const PendingCommand pending(market, market.pending_order_ids, task.command.order_id,
                                             true);
                const auto report = co_await sim::await_order(*market.pipeline, task.command);
                if (market.gateway) market.gateway->notify_external_execution(report);
                co_return HttpResult{200, place_response_json(report)};
            }
            const PendingCommand pending(market, market.pending_cancels, task.command.order_id,
                                         false);
            const auto report = co_await sim::await_cancel(*market.pipeline, task.command.uid,
                                                           task.command.order_id,
                                                           task.command.symbol);
            co_return HttpResult{200, cancel_response_json(market, report)};
        }
        catch (const sim::CoreTimeout &)
        {
            co_return error_response(504, "core_timeout");
        }
        catch (const sim::CoreUnavailable &)
        {
            co_return error_response(503, "core_unavailable");
        }
        catch (const sim::DuplicateOrderId &)
        {
            co_return error_response(409, "duplicate_order_id");
        }
        catch (const sim::CancelInFlight &)
        {
            co_return error_response(409, "cancel_in_flight");
        }
        catch (const std::exception &error)
        {
            co_return HttpResult{500, "{\"error\":\"internal_error\",\"detail\":\"" +
                                          json_escape(error.what()) + "\"}"};
        }
        catch (...)
        {
            co_return error_response(500, "internal_error");
        }
    }

    /// 在事件循环上注册一个市场的 HTTP 服务。
    /// 线程数与连接数无关：所有会话协程共享 io 线程，等待撮合结果时挂起即可。
    void serve_market(Market &market, asio::io_context &io)
    {
        sim::http::ServerSettings settings;
        // 请求体上限 2 MiB；空闲超时与 keep-alive 上限沿用原 httplib 口径（5 秒 / 100 次）
        settings.max_body_bytes = 2 * 1024 * 1024;
        settings.idle_timeout = std::chrono::seconds(5);
        settings.max_requests_per_connection = 100;
        market.http_server = std::make_unique<sim::http::Server>(
            io,
            [&market](const sim::http::Request &request) -> asio::awaitable<sim::http::Response>
            {
                const auto started = std::chrono::steady_clock::now();
                const auto [status, body] = co_await handle_request(market, request);
                sim::http::Response response;
                response.status = status;
                response.body = body;
                response.content_type = "application/json";
                const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                                         std::chrono::steady_clock::now() - started)
                                         .count();
                const auto log = "http " + request.method + " " + request.target +
                                 " status=" + std::to_string(status) +
                                 " elapsed_ms=" + std::to_string(elapsed);
                sim::log_message("info", log.c_str(), "sim.http",
                                 {"method", "path", "status", "elapsed_ms"});
                co_return response;
            },
            settings);
        // port=0 时由系统分配动态端口（测试脚本用这个口）
        market.port = market.http_server->listen("127.0.0.1", market.port);
        sim::log_message("info", (market.name + " HTTP listening on 127.0.0.1:" +
                                  std::to_string(market.port))
                                     .c_str(),
                         "sim.http");
    }

    std::uint16_t parse_port(const std::unordered_map<std::string, std::string> &config,
                             const std::string &key, std::uint16_t fallback)
    {
        const auto value = config_value(config, key);
        if (value.empty()) return fallback;
        unsigned int port{};
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), port);
        if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || port > 65535)
            throw std::runtime_error("端口号非法: " + value);
        return static_cast<std::uint16_t>(port);
    }

    std::optional<std::uint16_t> parse_optional_port(
        const std::unordered_map<std::string, std::string> &config, const std::string &key)
    {
        const auto value = config_value(config, key);
        if (value.empty()) return std::nullopt;
        return parse_port(config, key, 0);
    }

    /// 正整数配置项（例如事件循环线程数）
    std::size_t parse_count(const std::unordered_map<std::string, std::string> &config,
                            const std::string &key, std::size_t fallback)
    {
        const auto value = config_value(config, key);
        if (value.empty()) return fallback;
        std::size_t count{};
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), count);
        if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || count == 0)
            throw std::runtime_error("配置项非法: " + key);
        return count;
    }

    void initialize_market(Market &market, const std::unordered_map<std::string, std::string> &config)
    {
        const auto prefix = market.name + ".matcher.";
        const auto persistence = prefix + "persistence.";
        market.audit_path = config_value(config, persistence + "orders_log_path");
        const auto gateway_port = parse_optional_port(config, market.name + ".gateway_port");
        market.gateway_enabled = gateway_port.has_value();
        market.gateway_port = gateway_port.value_or(0);
        market.gateway_protocol = config_value(config, market.name + ".gateway_protocol", "sse");
        market.core_settings = sim::parse_pipeline_settings(
            [&config](const std::string &key, const std::string &fallback)
            {
                return config_value(config, key, fallback);
            },
            market.name);
        market.core.configure_shards(market.core_settings.risk_engines_num,
                                     market.core_settings.matching_engines_num);
        for (auto &spec : sim::load_symbol_info(config_value(config, prefix + "symbol_info_path")))
        {
            market.symbols.emplace(spec.symbol_id, spec);
            market.core.add_symbol(spec);
        }
        const auto accounts = sim::load_account_info(config_value(config, prefix + "account_info_path"));

        const auto wal_setting = config.find(persistence + "wal_path");
        if (wal_setting != config.end())
        {
            market.wal = std::make_unique<sim::Wal>(wal_setting->second);
            const auto replayed = market.wal->replay(
                [&market](const sim::WalEvent &event)
                {
                    switch (event.kind)
                    {
                    case sim::WalKind::add_user:
                        market.core.add_user(static_cast<sim::UserId>(event.payload[0]));
                        break;
                    case sim::WalKind::balance:
                    {
                        const auto uid = static_cast<sim::UserId>(event.payload[0]);
                        const auto currency = static_cast<sim::Currency>(event.payload[1]);
                        const auto amount = event.payload[2];
                        if (market.core.adjust_balance(uid, currency, amount) == sim::ResultCode::success)
                            market.mirror_balances[uid][currency] =
                                wrapping_add(market.mirror_balances[uid][currency], amount);
                        break;
                    }
                    case sim::WalKind::place:
                    {
                        const auto order = order_from_wal(event);
                        const auto result = market.core.place_order(order);
                        record_place_result(market, order, result);
                        break;
                    }
                    case sim::WalKind::cancel:
                    {
                        const auto uid = static_cast<sim::UserId>(event.payload[0]);
                        const auto order_id = static_cast<sim::OrderId>(event.payload[1]);
                        const auto symbol = static_cast<sim::SymbolId>(event.payload[2]);
                        const auto result = market.core.cancel_order(uid, order_id, symbol);
                        process_cancel_result(market, uid, order_id, symbol, result);
                        break;
                    }
                    }
                    return true;
                });
            if (replayed > 0)
            {
                sim::log_message("info",
                                 ("WAL 重放完成，恢复 " + std::to_string(replayed) + " 条记录，跳过账户引导")
                                     .c_str(),
                                 "sim.wal");
                return;
            }
        }

        // 全新启动：账户引导，并把开户与初始资金写入 WAL
        for (const auto &account : accounts)
        {
            const auto added = market.core.add_user(account.uid);
            if (added != sim::ResultCode::success) throw std::runtime_error("账户重复");
            if (market.core.adjust_balance(account.uid, account.currency, account.amount) !=
                sim::ResultCode::success)
                throw std::runtime_error("账户初始化失败");
            market.mirror_balances[account.uid][account.currency] = account.amount;
            sim::OrderCommand add_user;
            add_user.uid = account.uid;
            append_wal(market, add_user, sim::WalKind::add_user);
            sim::OrderCommand adjustment;
            adjustment.uid = account.uid;
            adjustment.currency = account.currency;
            adjustment.amount = account.amount;
            append_wal(market, adjustment, sim::WalKind::balance);
        }
    }

} // namespace

int main(int argc, char **argv)
{
#ifdef _WIN32
    WSADATA winsock_data{};
    if (WSAStartup(MAKEWORD(2, 2), &winsock_data) != 0)
    {
        std::cerr << "初始化 Winsock 失败\n";
        return 1;
    }
#endif
    try
    {
        std::string config_path = "conf/config.toml";
        for (int index = 1; index < argc; ++index)
        {
            const std::string_view argument(argv[index]);
            if (argument != "--config")
            {
                std::cerr << "未知参数: " << argument << "（用法: exchange-simulator [--config <path>]）\n";
                return 2;
            }
            if (++index == argc)
            {
                std::cerr << "--config 需要指定配置文件路径\n";
                return 2;
            }
            config_path = argv[index];
        }
        const auto config = parse_config(config_path);
        const auto configured_log_level = config_value(config, "logging.level", "info");
        sim::configure_logging(configured_log_level.c_str(), std::getenv("SIM_LOG"));
        sim::install_shutdown_handlers();
        sim::log_message("info", "配置加载完成", "sim.main");

        std::atomic_bool http_failed{};
        // ── 接入层：单线程事件循环 ────────────────────────────────────
        // HTTP 只占 1~2 个核，剩下的核全留给撮合：连接数只增加内存占用，
        // 不再增加线程。io_context 声明在 markets 之前，保证销毁顺序是
        // "服务器 → 市场 → io_context"，会话协程不会引用到已析构的 io_context。
        const auto io_thread_count =
            std::clamp<std::size_t>(parse_count(config, "server.io_threads", 1), 1, 16);
        auto http_io = std::make_unique<asio::io_context>(static_cast<int>(io_thread_count));
        auto http_work = asio::make_work_guard(*http_io);

        std::vector<std::unique_ptr<Market>> markets;
        for (const auto &name : {std::string("sse"), std::string("szse")})
        {
            if (config_value(config, name + ".enabled", "true") != "true") continue;
            auto market = std::make_unique<Market>();
            market->name = name;
            const auto default_port = name == "sse" ? 8080 : 8081;
            market->port = parse_port(config, name + ".server_port", static_cast<std::uint16_t>(default_port));
            initialize_market(*market, config);
            auto *market_ptr = market.get();
            market->pipeline = std::make_unique<sim::CommandPipeline>(
                market->core_settings,
                [market_ptr](const sim::OrderCommand &command)
                {
                    return market_ptr->core.place_order(command);
                },
                [market_ptr](sim::UserId uid, sim::OrderId order_id, sim::SymbolId symbol)
                {
                    return market_ptr->core.cancel_order(uid, order_id, symbol);
                },
                [market_ptr](const sim::OrderCommand &command, const sim::ExecutionReport &report)
                {
                    process_order_result(*market_ptr, command, report);
                },
                [market_ptr](sim::UserId uid, sim::OrderId order_id, sim::SymbolId symbol,
                             const sim::CancelReport &report)
                {
                    process_cancel_result(*market_ptr, uid, order_id, symbol, report);
                },
                sim::CommandPipeline::DroppedOrderResultProcessor{},
                [market_ptr](const sim::OrderCommand &command, bool is_cancel)
                {
                    append_wal(*market_ptr, command,
                               is_cancel ? sim::WalKind::cancel : sim::WalKind::place);
                });
            if (market->gateway_enabled)
            {
                market->gateway = std::make_unique<sim::Gateway>(
                    market->gateway_protocol, market->gateway_port,
                    [market_ptr](const sim::OrderCommand &command)
                    {
                        try
                        {
                            return submit_order(*market_ptr, command);
                        }
                        catch (const sim::DuplicateOrderId &)
                        {
                            sim::ExecutionReport duplicate;
                            duplicate.order_id = command.order_id;
                            duplicate.result_code = sim::ResultCode::duplicate_order_id;
                            return duplicate;
                        }
                    },
                    [market_ptr](sim::UserId uid, sim::OrderId order_id, sim::SymbolId symbol)
                    {
                        return market_ptr->pipeline->submit_cancel(uid, order_id, symbol);
                    });
            }
            markets.push_back(std::move(market));
        }

        std::vector<std::jthread> gateways;
        for (auto &market : markets)
        {
            auto *market_ptr = market.get();
            try
            {
                serve_market(*market_ptr, *http_io);
            }
            catch (const std::exception &error)
            {
                std::cerr << error.what() << '\n';
                http_failed.store(true, std::memory_order_release);
                sim::request_shutdown();
                continue;
            }
            if (market->gateway)
            {
                gateways.emplace_back([market_ptr]
                                      {
                    try
                    {
                        market_ptr->gateway->run();
                    }
                    catch (const std::exception &error)
                    {
                        const auto target = market_ptr->gateway_protocol == "szse"
                                                ? "sim.gateway.szse"
                                                : "sim.gateway.sse";
                        sim::log_message("error", error.what(), target);
                    } });
            }
        }

        // io 线程数量固定为 io_thread_count：连接再多也不会多出线程
        std::vector<std::jthread> io_threads;
        for (std::size_t index = 0; index < io_thread_count; ++index)
            io_threads.emplace_back([&http_io] { http_io->run(); });

        sim::log_message("info", "就绪，等待订单（Ctrl-C 停止）", "sim.main");
        while (!sim::shutdown_requested())
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        sim::log_message("info", "收到停止信号，停止接入并排空撮合队列", "sim.main");

        // 停机顺序是有讲究的（协程生命周期依赖它）：
        //   1) 关监听、断开在连会话（在 io 线程内执行）；
        //   2) 停事件循环、回收 io 线程；
        //   3) 再拆流水线——结果线程 join 之后不可能再有结果投递回 io_context；
        //   4) 最后才轮到 io_context / 服务器析构。
        for (const auto &market : markets)
            if (market->http_server) market->http_server->stop();
        http_work.reset();
        http_io->stop();
        io_threads.clear();
        gateways.clear();
        for (auto &market : markets) market->pipeline.reset();
        for (auto &market : markets) market->http_server.reset();
        sim::log_message("info", "已退出", "sim.main");
        if (http_failed.load(std::memory_order_acquire)) return 1;
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
#ifdef _WIN32
        WSACleanup();
#endif
        return 1;
    }
    return 0;
}
