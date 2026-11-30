#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace sim {

using UserId = std::uint64_t;
using OrderId = std::uint64_t;
using SymbolId = std::int32_t;
using Currency = std::int32_t;
using Price = std::int64_t;
using Size = std::int64_t;

enum class Side { bid, ask };
enum class OrderType {
    gtc, ioc, fok, fok_budget, ioc_budget, post_only,
    stop_limit, stop_market, iceberg, day, gtd
};
enum class ResultCode {
    new_command,
    success,
    auth_invalid_user,
    risk_nsf,
    invalid_symbol,
    invalid_reserve_bid_price,
    matching_invalid_order_book_id,
    matching_unknown_order_id,
    matching_invalid_order_size,
    duplicate_order_id,
    user_already_exists,
    unsupported_command
};
enum class EventType { trade, reject, reduce };

struct SymbolSpec {
    SymbolId symbol_id{};
    std::int32_t symbol_type{};
    Currency base_currency{};
    Currency quote_currency{};
    std::int64_t base_scale_k{1};
    std::int64_t quote_scale_k{1};
    std::int64_t taker_fee{};
    std::int64_t maker_fee{};
    std::int64_t margin_buy{};
    std::int64_t margin_sell{};
};

struct TradeEvent {
    EventType type{EventType::trade};
    Size size{};
    Price price{};
    OrderId matched_order_id{};
    UserId matched_order_uid{};
    Price bidder_hold_price{};
};

struct OrderCommand {
    UserId uid{};
    OrderId order_id{};
    SymbolId symbol{};
    Price price{};
    Price reserve_price{};
    Size size{};
    Side side{Side::bid};
    OrderType type{OrderType::gtc};
    std::optional<std::int64_t> expire_time;
    Currency currency{};
    std::int64_t amount{};
    std::int64_t tid{};
};

struct ExecutionReport {
    OrderId order_id{};
    ResultCode result_code{ResultCode::new_command};
    bool accepted{};
    Size leaves_qty{};
    std::vector<TradeEvent> trades;
};

struct CancelReport {
    OrderId order_id{};
    ResultCode result_code{ResultCode::new_command};
    bool accepted{};
    std::optional<Size> leaves_qty;
};

} // namespace sim
