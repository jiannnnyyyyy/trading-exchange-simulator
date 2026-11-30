#include "sim/matching_core.hpp"

#include <algorithm>
#include <bit>
#include <iterator>
#include <limits>
#include <stdexcept>

namespace sim {
namespace {

std::int64_t wrapping_multiply(std::int64_t left, std::int64_t right) {
    return std::bit_cast<std::int64_t>(
        std::bit_cast<std::uint64_t>(left) * std::bit_cast<std::uint64_t>(right));
}

std::int64_t wrapping_add(std::int64_t left, std::int64_t right) {
    return std::bit_cast<std::int64_t>(
        std::bit_cast<std::uint64_t>(left) + std::bit_cast<std::uint64_t>(right));
}

std::int64_t wrapping_subtract(std::int64_t left, std::int64_t right) {
    return std::bit_cast<std::int64_t>(
        std::bit_cast<std::uint64_t>(left) - std::bit_cast<std::uint64_t>(right));
}

std::int64_t quote_amount(Size size, Price price, std::int64_t scale) {
    return wrapping_multiply(wrapping_multiply(size, price), scale);
}

Currency debit_currency(const OrderCommand& command, const SymbolSpec& spec) {
    return command.side == Side::bid ? spec.quote_currency : spec.base_currency;
}

/// 冻结/解冻时实际使用的单价：预算类订单按委托价，其余按预留价
Price effective_reserve(const OrderCommand& command) {
    return command.type == OrderType::fok_budget || command.type == OrderType::ioc_budget
               ? command.price
               : command.reserve_price;
}

std::int64_t held_amount(const OrderCommand& command, const SymbolSpec& spec, Size size) {
    if (command.side == Side::ask) return wrapping_multiply(size, spec.base_scale_k);
    return wrapping_add(quote_amount(size, effective_reserve(command), spec.quote_scale_k),
                        wrapping_multiply(size, spec.taker_fee));
}

} // namespace

// ─────────────────────────────────────────────────────────────────────
//  订单池
// ─────────────────────────────────────────────────────────────────────

MatchingCore::OrderIndex MatchingCore::OrderPool::insert(const RestingOrder& order) {
    OrderIndex index = free_head;
    if (index != kNoOrder) {
        free_head = slots[index].next;
        slots[index] = order;
        slots[index].prev = kNoOrder;
        slots[index].next = kNoOrder;
        return index;
    }
    index = static_cast<OrderIndex>(slots.size());
    slots.push_back(order);
    return index;
}

bool MatchingCore::OrderPool::contains(OrderIndex index) const {
    // 下标 0 不会被分配，所以 0 天然表示"不存在"；上界检查防止越界读。
    return index != kNoOrder && index < static_cast<OrderIndex>(slots.size());
}

void MatchingCore::OrderPool::erase(OrderIndex index) {
    auto& slot = slots[index];
    slot = RestingOrder{};
    slot.next = free_head;
    free_head = index;
}

// ─────────────────────────────────────────────────────────────────────
//  价位链表
// ─────────────────────────────────────────────────────────────────────

void MatchingCore::push_back(OrderBook& book, OrderIndex index) {
    auto& order = book.book_orders.get(index);
    auto& levels = book.entries(order.side);
    auto level_it = levels.find(order.price);
    if (level_it == levels.end())
        level_it = levels.try_emplace(order.price, PriceLevel{}).first;
    auto& level = level_it->second;
    order.prev = level.tail;
    order.next = kNoOrder;
    if (level.tail == kNoOrder)
        level.head = index;
    else
        book.book_orders.get(level.tail).next = index;
    level.tail = index;
    level.volume = wrapping_add(level.volume, order.leaves);
    ++level.orders;
}

void MatchingCore::unlink(OrderBook& book, OrderIndex index) {
    const auto& order = book.book_orders.get(index);
    auto& levels = book.entries(order.side);
    const auto level_it = levels.find(order.price);
    if (level_it == levels.end()) return;
    auto& level = level_it->second;
    const auto prev = order.prev;
    const auto next = order.next;
    if (prev == kNoOrder)
        level.head = next;
    else
        book.book_orders.get(prev).next = next;
    if (next == kNoOrder)
        level.tail = prev;
    else
        book.book_orders.get(next).prev = prev;
    book.book_orders.get(index).prev = kNoOrder;
    book.book_orders.get(index).next = kNoOrder;
    level.volume = wrapping_subtract(level.volume, order.leaves);
    if (level.orders > 0) --level.orders;
    if (level.empty()) levels.erase(level_it);
}

void MatchingCore::remove_order(OrderBook& book, OrderIndex index) {
    const auto id = book.book_orders.get(index).id;
    unlink(book, index);
    book.order_index.erase(id);
    book.book_orders.erase(index);
}

// ─────────────────────────────────────────────────────────────────────
//  配置与账户
// ─────────────────────────────────────────────────────────────────────

void MatchingCore::configure_shards(std::size_t risk_engines_num,
                                    std::size_t matching_engines_num) {
    if (!risk_symbols_[0].empty() || !matching_books_[0].empty() || !balances_[0].empty())
        throw std::runtime_error("撮合引擎必须在配置分片后初始化数据");
    if (!std::has_single_bit(risk_engines_num) ||
        !std::has_single_bit(matching_engines_num))
        throw std::runtime_error("撮合与风控引擎数量必须是 2 的幂");
    risk_symbols_.resize(risk_engines_num);
    balances_.resize(risk_engines_num);
    matching_books_.resize(matching_engines_num);
}

std::size_t MatchingCore::risk_shard(UserId uid) const {
    return static_cast<std::size_t>(uid & static_cast<UserId>(balances_.size() - 1));
}

std::size_t MatchingCore::matching_shard(SymbolId symbol) const {
    return static_cast<std::size_t>(static_cast<std::uint32_t>(symbol) &
                                    static_cast<std::uint32_t>(matching_books_.size() - 1));
}

void MatchingCore::add_symbol(SymbolSpec spec) {
    matching_books_[matching_shard(spec.symbol_id)].try_emplace(spec.symbol_id);
    for (auto& engine_symbols : risk_symbols_)
        engine_symbols.insert_or_assign(spec.symbol_id, spec);
}

ResultCode MatchingCore::add_user(UserId uid) {
    return balances_[risk_shard(uid)].try_emplace(uid).second
        ? ResultCode::success : ResultCode::user_already_exists;
}

ResultCode MatchingCore::adjust_balance(UserId uid, Currency currency, std::int64_t amount) {
    auto& engine_balances = balances_[risk_shard(uid)];
    const auto user = engine_balances.find(uid);
    if (user == engine_balances.end()) return ResultCode::auth_invalid_user;
    user->second[currency] = wrapping_add(user->second[currency], amount);
    return ResultCode::success;
}

ResultCode MatchingCore::check_and_freeze(const OrderCommand& command, const SymbolSpec& spec) {
    auto& engine_balances = balances_[risk_shard(command.uid)];
    const auto user = engine_balances.find(command.uid);
    if (user == engine_balances.end()) return ResultCode::auth_invalid_user;
    const auto currency = debit_currency(command, spec);
    auto& available = user->second[currency];
    const auto amount = held_amount(command, spec, command.size);
    if (available < amount) return ResultCode::risk_nsf;
    available -= amount;
    return ResultCode::success;
}

// ─────────────────────────────────────────────────────────────────────
//  FOK 预算检查
// ─────────────────────────────────────────────────────────────────────

bool MatchingCore::meets_fok_budget(const OrderCommand& command, const OrderBook& book) const {
    Size remaining = command.size;
    std::int64_t budget = 0;
    // 注意：这里**不**按限价截断扫描，只按可用数量累加整条对手盘。
    // 这是 matching-core v0.2.2 的原始语义（check_budget_to_fill 不读限价），
    // 也是 rust_parity 与 Rust 服务对拍一致的原因，请勿"顺手修正"。
    // 吃单方是买单 → 对手方是卖盘，从最低价开始；卖单 → 从最高价开始。
    // 两侧 map 都是降序，卖盘用反向迭代器即可变成升序。
    auto scan = [&](auto begin, auto end) {
        for (auto level_it = begin; level_it != end && remaining > 0; ++level_it) {
            const auto price = level_it->first;
            const auto& level = level_it->second;
            // 整档都在预算内：整档计入，不必逐单遍历（与逐单遍历结果等价）
            if (level.volume <= remaining) {
                budget = wrapping_add(budget, wrapping_multiply(level.volume, price));
                remaining -= level.volume;
                continue;
            }
            for (auto index = level.head; index != kNoOrder && remaining > 0;
                 index = book.book_orders.get(index).next) {
                const auto& order = book.book_orders.get(index);
                const auto amount = std::min(remaining, order.leaves);
                budget = wrapping_add(budget, wrapping_multiply(amount, price));
                remaining -= amount;
            }
        }
    };
    if (command.side == Side::bid) scan(book.asks.rbegin(), book.asks.rend());
    else scan(book.bids.begin(), book.bids.end());
    if (remaining != 0) return false;
    if (budget == std::numeric_limits<std::int64_t>::max()) return false;
    return command.side == Side::bid ? budget <= command.price : budget >= command.price;
}

// ─────────────────────────────────────────────────────────────────────
//  成交与退款
// ─────────────────────────────────────────────────────────────────────

void MatchingCore::settle_trade(const OrderCommand& taker, const RestingOrder& maker,
                                const SymbolSpec& spec, Size size, Price price) {
    const bool taker_sells = taker.side == Side::ask;
    // 吃单方余额映射在撮合循环里已解析过，这里直接用缓存指针省掉两次哈希查找；
    // maker 每笔不同，仍走一次分片 + 一次用户查找。
    auto& taker_balance = taker_balances_ != nullptr
        ? *taker_balances_
        : balances_[risk_shard(taker.uid)][taker.uid];
    auto& maker_balance = balances_[risk_shard(maker.uid)][maker.uid];
    if (taker_sells) {
        const auto income = wrapping_subtract(quote_amount(size, price, spec.quote_scale_k),
                                              wrapping_multiply(size, spec.taker_fee));
        taker_balance[spec.quote_currency] = wrapping_add(taker_balance[spec.quote_currency], income);
        const auto refund = quote_amount(size, wrapping_subtract(maker.reserve_price, price),
                                         spec.quote_scale_k);
        maker_balance[spec.quote_currency] = wrapping_add(maker_balance[spec.quote_currency], refund);
        maker_balance[spec.base_currency] = wrapping_add(maker_balance[spec.base_currency],
            wrapping_multiply(size, spec.base_scale_k));
    } else {
        const auto refund = quote_amount(size, wrapping_subtract(taker.reserve_price, price),
                                         spec.quote_scale_k);
        taker_balance[spec.quote_currency] = wrapping_add(taker_balance[spec.quote_currency], refund);
        taker_balance[spec.base_currency] = wrapping_add(taker_balance[spec.base_currency],
            wrapping_multiply(size, spec.base_scale_k));
        const auto income = wrapping_subtract(quote_amount(size, price, spec.quote_scale_k),
                                              wrapping_multiply(size, spec.maker_fee));
        maker_balance[spec.quote_currency] = wrapping_add(maker_balance[spec.quote_currency], income);
    }
}

void MatchingCore::refund_remainder(const OrderCommand& command, const SymbolSpec& spec, Size size) {
    if (size <= 0) return;
    // 全额解冻：卖方退剩余商品，买方退剩余本金 + 手续费。
    // 与 cancel_order 的解冻口径一致，保证镜像余额和核心余额不会分叉。
    auto& balance = balances_[risk_shard(command.uid)][command.uid][debit_currency(command, spec)];
    balance = wrapping_add(balance, held_amount(command, spec, size));
}

// ─────────────────────────────────────────────────────────────────────
//  下单
// ─────────────────────────────────────────────────────────────────────

ExecutionReport MatchingCore::place_order(const OrderCommand& command) {
    ExecutionReport report;
    report.order_id = command.order_id;
    report.leaves_qty = std::max<Size>(0, command.size);
    const auto& symbol_engine = risk_symbols_[risk_shard(command.uid)];
    const auto spec_it = symbol_engine.find(command.symbol);
    if (spec_it == symbol_engine.end()) {
        report.result_code = ResultCode::matching_invalid_order_book_id;
        return report;
    }
    const auto& spec = spec_it->second;
    // 数量/价格非法时在冻结之前就拒绝，避免"扣了钱又退不回来"
    if (command.size <= 0 || command.price <= 0) {
        report.result_code = ResultCode::matching_invalid_order_size;
        return report;
    }
    const auto risk = check_and_freeze(command, spec);
    if (risk != ResultCode::success) {
        report.result_code = risk;
        return report;
    }
    if (command.type != OrderType::gtc && command.type != OrderType::ioc &&
        command.type != OrderType::fok_budget) {
        // 不支持的订单类型：解冻并明确拒绝，不能受理后把资金永久扣在手里
        refund_remainder(command, spec, command.size);
        report.result_code = ResultCode::unsupported_command;
        report.accepted = false;
        report.leaves_qty = command.size;
        return report;
    }

    auto& book = matching_books_[matching_shard(command.symbol)].at(command.symbol);
    const bool duplicate_gtc = command.type == OrderType::gtc &&
                               book.order_index.contains(command.order_id);
    if (command.type == OrderType::fok_budget && !meets_fok_budget(command, book)) {
        refund_remainder(command, spec, command.size);
        report.result_code = ResultCode::success;
        report.accepted = true;
        report.leaves_qty = command.size;
        // 拒绝事件带上冻结价，镜像侧据此解冻同样的金额（两本账保持一致）
        report.trades.push_back({EventType::reject, command.size, command.price, 0, 0,
                                 effective_reserve(command)});
        return report;
    }

    const bool taker_bid = command.side == Side::bid;
    Size remaining = command.size;
    // 吃单方余额映射整条撮合里不变，先解析一次，成交结算直接复用（省掉每笔两次哈希查找）。
    taker_balances_ = &balances_[risk_shard(command.uid)][command.uid];
    struct TakerBalanceGuard {
        std::unordered_map<Currency, std::int64_t>** slot;
        ~TakerBalanceGuard() { *slot = nullptr; }
    } guard{&taker_balances_};
    // 撮合循环只做下标手术：每笔 maker 的摘除都是 O(1)，成本与同价位档深无关。
    // 迭代器必须在进入档位之前取好——档位被吃完时 remove_order 会 erase 掉它。
    auto match_levels = [&](auto begin, auto end) {
        for (auto level_it = begin; level_it != end && remaining > 0;) {
            const auto price = level_it->first;
            auto next_level_it = std::next(level_it);
            // 撮合按限价截断：卖单只吃 >= 限价的买盘、买单只吃 <= 限价的卖盘。
            if (taker_bid ? price > command.price : price < command.price) break;
            auto& level = level_it->second;
            auto index = level.head;
            while (index != kNoOrder && remaining > 0) {
                auto& maker = book.book_orders.get(index);
                const auto next_index = maker.next;
                const auto traded = std::min(remaining, maker.leaves);
                settle_trade(command, maker, spec, traded, price);
                report.trades.push_back({EventType::trade, traded, price, maker.id, maker.uid,
                                         taker_bid ? command.reserve_price : maker.reserve_price});
                maker.leaves -= traded;
                level.volume = wrapping_subtract(level.volume, traded);
                remaining -= traded;
                if (maker.leaves == 0) remove_order(book, index);
                index = next_index;
            }
            level_it = next_level_it;
        }
    };
    // 吃单方是买单 → 打卖盘（升序）；卖单 → 打买盘（降序）。两侧 map 都是降序，
    // 因此买盘正向遍历、卖盘反向遍历。
    if (taker_bid) match_levels(book.asks.rbegin(), book.asks.rend());
    else match_levels(book.bids.begin(), book.bids.end());

    report.accepted = true;
    report.result_code = ResultCode::success;
    report.leaves_qty = remaining;
    if (remaining > 0 && (command.type == OrderType::ioc || duplicate_gtc)) {
        refund_remainder(command, spec, remaining);
        report.trades.push_back({EventType::reject, remaining, command.price, 0, 0,
                                 effective_reserve(command)});
    } else if (remaining > 0 && command.type == OrderType::gtc) {
        RestingOrder order;
        order.id = command.order_id;
        order.uid = command.uid;
        order.symbol = command.symbol;
        order.side = command.side;
        order.price = command.price;
        order.reserve_price = command.reserve_price;
        order.leaves = remaining;
        const auto index = book.book_orders.insert(order);
        book.order_index.emplace(command.order_id, index);
        push_back(book, index);
    }
    return report;
}

// ─────────────────────────────────────────────────────────────────────
//  撤单
// ─────────────────────────────────────────────────────────────────────

CancelReport MatchingCore::cancel_order(UserId uid, OrderId order_id) {
    for (const auto& shard : matching_books_) {
        for (const auto& [symbol, book] : shard) {
            const auto entry = book.order_index.find(order_id);
            if (entry == book.order_index.end()) continue;
            if (book.book_orders.get(entry->second).uid == uid)
                return cancel_order(uid, order_id, symbol);
        }
    }
    CancelReport report;
    report.order_id = order_id;
    report.result_code = ResultCode::matching_unknown_order_id;
    return report;
}

CancelReport MatchingCore::cancel_order(UserId uid, OrderId order_id, SymbolId symbol) {
    CancelReport report;
    report.order_id = order_id;
    auto& books = matching_books_[matching_shard(symbol)];
    const auto book_entry = books.find(symbol);
    if (book_entry == books.end()) {
        report.result_code = ResultCode::matching_invalid_order_book_id;
        return report;
    }
    auto& book = book_entry->second;
    const auto entry = book.order_index.find(order_id);
    if (entry == book.order_index.end()) {
        report.result_code = ResultCode::matching_unknown_order_id;
        return report;
    }
    const auto index = entry->second;
    const auto order = book.book_orders.get(index);
    if (order.uid != uid) {
        report.result_code = ResultCode::matching_unknown_order_id;
        return report;
    }
    const auto& spec = risk_symbols_[risk_shard(uid)].at(order.symbol);
    OrderCommand refund_command;
    refund_command.uid = uid;
    refund_command.order_id = order_id;
    refund_command.symbol = order.symbol;
    refund_command.price = order.price;
    refund_command.reserve_price = order.reserve_price;
    refund_command.size = order.leaves;
    refund_command.side = order.side;
    auto& available = balances_[risk_shard(uid)][uid][debit_currency(refund_command, spec)];
    available = wrapping_add(available, held_amount(refund_command, spec, order.leaves));
    remove_order(book, index);
    report.result_code = ResultCode::success;
    report.accepted = true;
    report.leaves_qty = 0;
    return report;
}

// ─────────────────────────────────────────────────────────────────────
//  查询
// ─────────────────────────────────────────────────────────────────────

std::optional<std::int64_t> MatchingCore::balance(UserId uid, Currency currency) const {
    const auto& engine_balances = balances_[risk_shard(uid)];
    const auto user = engine_balances.find(uid);
    if (user == engine_balances.end()) return std::nullopt;
    const auto account = user->second.find(currency);
    if (account == user->second.end()) return 0;
    return account->second;
}

std::map<Currency, std::int64_t> MatchingCore::balances(UserId uid) const {
    std::map<Currency, std::int64_t> result;
    const auto& engine_balances = balances_[risk_shard(uid)];
    const auto user = engine_balances.find(uid);
    if (user == engine_balances.end()) return result;
    result.insert(user->second.begin(), user->second.end());
    return result;
}

} // namespace sim
