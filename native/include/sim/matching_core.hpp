#pragma once

#include "sim/types.hpp"

#include <map>
#include <unordered_map>
#include <utility>
#include <vector>

namespace sim {

class MatchingCore {
public:
    void configure_shards(std::size_t risk_engines_num, std::size_t matching_engines_num);
    void add_symbol(SymbolSpec spec);
    ResultCode add_user(UserId uid);
    ResultCode adjust_balance(UserId uid, Currency currency, std::int64_t amount);
    ExecutionReport place_order(const OrderCommand& command);
    CancelReport cancel_order(UserId uid, OrderId order_id);
    CancelReport cancel_order(UserId uid, OrderId order_id, SymbolId symbol);
    std::optional<std::int64_t> balance(UserId uid, Currency currency) const;
    std::map<Currency, std::int64_t> balances(UserId uid) const;

private:
    /// 池内订单索引。0 是哨兵（表示"无"），与 matching-core v0.2.2 的 OrderIdx 约定一致。
    using OrderIndex = std::uint32_t;
    static constexpr OrderIndex kNoOrder = 0;

    /// 挂单。池内下标一旦分配就不再移动，因此同价位链表用下标而不是指针，
    /// 不额外吃一次间接寻址，也不受容器扩容影响。
    struct RestingOrder {
        OrderId id{};
        UserId uid{};
        SymbolId symbol{};
        Side side{Side::bid};
        Price price{};
        Price reserve_price{};
        Size leaves{};
        OrderIndex prev{kNoOrder};
        OrderIndex next{kNoOrder};
    };

    /// 单价位 FIFO 队列：侵入式双向链表 + 汇总数量。
    /// 对应 matching-core v0.2.2 `direct.rs` 里的 Bucket（head/tail/volume/num_orders）。
    struct PriceLevel {
        OrderIndex head{kNoOrder};
        OrderIndex tail{kNoOrder};
        Size volume{};
        std::uint32_t orders{};

        bool empty() const { return head == kNoOrder; }
    };

    /// 订单池。空位串成链表，分配与归还都是 O(1)，成交路径不再调用分配器。
    struct OrderPool {
        std::vector<RestingOrder> slots{RestingOrder{}};
        OrderIndex free_head{kNoOrder};

        OrderIndex insert(const RestingOrder& order);
        RestingOrder& get(OrderIndex index) { return slots[index]; }
        const RestingOrder& get(OrderIndex index) const { return slots[index]; }
        bool contains(OrderIndex index) const;
        void erase(OrderIndex index);
    };

    /// 单一标的的订单簿。
    /// `std::map` 只承担"按价取最优档"和价位有序遍历；真正的撮合与摘单都落在价位内的
    /// O(1) 链表上，因此成本与同价位档深无关（不再有 vector::erase 的 O(档深) 平移）。
    /// 买卖两侧共用同一个降序比较器，便于统一走一套链表操作；卖侧按需反向遍历。
    using PriceMap = std::map<Price, PriceLevel, std::greater<>>;

    struct OrderBook {
        PriceMap bids;
        PriceMap asks;
        OrderPool book_orders;
        std::unordered_map<OrderId, OrderIndex> order_index;

        PriceMap& entries(Side side) { return side == Side::bid ? bids : asks; }
        const PriceMap& entries(Side side) const { return side == Side::bid ? bids : asks; }
    };

    ResultCode check_and_freeze(const OrderCommand& command, const SymbolSpec& spec);
    void settle_trade(const OrderCommand& taker, const RestingOrder& maker,
                      const SymbolSpec& spec, Size size, Price price);
    void refund_remainder(const OrderCommand& command, const SymbolSpec& spec, Size size);
    bool meets_fok_budget(const OrderCommand& command, const OrderBook& book) const;
    std::size_t risk_shard(UserId uid) const;
    std::size_t matching_shard(SymbolId symbol) const;

    // 价位内链表的原子操作
    void push_back(OrderBook& book, OrderIndex index);
    void unlink(OrderBook& book, OrderIndex index);
    void remove_order(OrderBook& book, OrderIndex index);

    std::vector<std::unordered_map<SymbolId, SymbolSpec>> risk_symbols_{{}};
    std::vector<std::unordered_map<SymbolId, OrderBook>> matching_books_{{}};
    std::vector<std::unordered_map<UserId, std::unordered_map<Currency, std::int64_t>>> balances_{{}};
    /// 当前撮合中的吃单方余额映射缓存（仅在 place_order 内部有效）。
    std::unordered_map<Currency, std::int64_t>* taker_balances_{nullptr};
};

} // namespace sim
