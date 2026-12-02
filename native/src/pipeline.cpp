// 撮合流水线：Disruptor 结构 + 池化结果槽。
//
// 算法参考 disruptor 3.x（LMAX 风格的环形缓冲 + 序号屏障）：
//
//   序号 / 游标           Sequence(int64) + Cursor(CachePadded<atomic<Sequence>>)
//   屏障                  Barrier（虚基类）+ 单/多生产者、单消费者三个实现
//   环形缓冲              RingBuffer：预分配 Event 数组，发布时原地覆盖
//   批量发布              publish_batch：一次认领一批、一次发布一批
//   空位水位              clear_of_consumers_ / multi_clear_of_consumers_
//   停机标记              shutdown_sequence_
//   等待策略              WaitStrategy：自旋 -> 提示自旋 -> yield -> 停靠
//
// 提交路径上没有任何堆分配：环形缓冲槽位在构造时分配，结果槽从固定池里取，
// 等待结果靠状态位自旋（超时后才停靠），因此每笔订单不进内核、不做引用计数。
//
// 对外语义：submit_order / submit_cancel 同步等待结果，入口队列形成背压，
// 超过 execute_timeout 抛 CoreTimeout，结果通道溢出走"丢弃 + 超时"路径，
// before_publish 在发布前执行（WAL 先写后执行）。

#include "sim/errors.hpp"
#include "sim/pipeline.hpp"
#include "sim/runtime.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#if defined(_MSC_VER)
#include <intrin.h>
#endif

namespace sim {
namespace {

using Sequence = std::int64_t;
constexpr Sequence kNone = -1;

/// 停靠（park）前先自旋的轮数：覆盖住绝大多数撮合往返，避免进入内核唤醒
constexpr std::uint32_t kSpinBeforePark = 2048;
/// 生产者等空位时的自旋预算
constexpr std::uint32_t kSpinWhileFull = 8192;

/// 64 字节对齐包装，消除相邻热点原子量之间的伪共享
template <typename T> struct CachePadded {
    alignas(64) T value;
};

/// 自旋提示（x86 上是 pause 指令）
inline void spin_loop_hint() noexcept {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
    _mm_pause();
#elif (defined(__GNUC__) || defined(__clang__)) && (defined(__x86_64__) || defined(__i386__))
    __builtin_ia32_pause();
#elif defined(_M_ARM64) || defined(__aarch64__)
    __yield();
#else
    std::this_thread::yield();
#endif
}

std::size_t normalize_power_of_two(std::size_t value) {
    return std::bit_ceil(std::max<std::size_t>(value, 1));
}

// ─────────────────────────────────────────────────────────────────────
//  序号与屏障
// ─────────────────────────────────────────────────────────────────────

/// 序号容器。写入用 Release，读取用 Relaxed，配对的 Acquire fence 由调用方给出。
class Cursor {
public:
    explicit Cursor(Sequence start) : counter_{start} {}

    void store(Sequence sequence) {
        counter_.value.store(sequence, std::memory_order_release);
    }
    Sequence relaxed_value() const {
        return counter_.value.load(std::memory_order_relaxed);
    }
    bool compare_exchange(Sequence current, Sequence next) {
        return counter_.value.compare_exchange_strong(current, next, std::memory_order_acq_rel,
                                                      std::memory_order_relaxed);
    }

private:
    CachePadded<std::atomic<Sequence>> counter_;
};

/// 屏障：回答"从 previous 起最多能读到哪个序号"
class Barrier {
public:
    virtual ~Barrier() = default;
    virtual Sequence get_after(Sequence previous) const = 0;
};

/// 单消费者进度屏障：生产者据此判断环形缓冲还剩多少空位
class SingleConsumerBarrier final : public Barrier {
public:
    explicit SingleConsumerBarrier(const Cursor &cursor) : cursor_(cursor) {}
    Sequence get_after(Sequence) const override {
        return cursor_.relaxed_value();
    }

private:
    const Cursor &cursor_;
};

/// 单生产者屏障：发布即游标前移
class SingleProducerBarrier final : public Barrier {
public:
    Sequence get_after(Sequence) const override {
        return cursor_.relaxed_value();
    }
    void publish(Sequence sequence) {
        cursor_.store(sequence);
    }

private:
    Cursor cursor_{kNone};
};

/// 多生产者屏障：CAS 抢序号 + 每槽位一比特的发布位图
///
/// 位图编码：某槽位在第 r 轮（r = seq >> log2(size)）被发布后，其比特等于 r & 1；
/// 尚未发布时等于 (r + 1) & 1。这里按每个序号各自的轮次奇偶判定，
/// 因此任意环容量都成立（上游的滚动 flag 写法隐含要求容量 >= 64）。
class MultiProducerBarrier final : public Barrier {
public:
    explicit MultiProducerBarrier(std::size_t size)
        : words_((size + 63) / 64), index_mask_(size - 1),
          index_shift_(static_cast<unsigned>(std::countr_zero(size))) {
        for (auto &word : words_) word.store(~0ULL, std::memory_order_relaxed);
    }

    /// 从 previous 本身开始检查连续已发布的序号；previous 未发布时返回 previous - 1
    Sequence get_after(Sequence previous) const override {
        auto highest = previous - 1;
        for (std::size_t step = 0; step <= index_mask_; ++step) {
            const auto sequence = previous + static_cast<Sequence>(step);
            if (!is_published(sequence)) break;
            highest = sequence;
        }
        return highest;
    }

    /// 抢一个序号；失败说明有其他生产者先抢到了，由调用方重试
    bool try_claim(Sequence &claimed) {
        auto current = cursor_.relaxed_value();
        const auto next = current + 1;
        if (!cursor_.compare_exchange(current, next)) return false;
        claimed = next;
        return true;
    }

    /// 翻转发布位（Release：保证槽位内容先于发布可见）
    void publish(Sequence sequence) {
        const auto slot = static_cast<std::size_t>(sequence) & index_mask_;
        words_[slot >> 6].fetch_xor(1ULL << (slot & 63), std::memory_order_release);
    }

    Sequence cursor_position() const {
        return cursor_.relaxed_value();
    }

private:
    bool is_published(Sequence sequence) const {
        const auto slot = static_cast<std::size_t>(sequence) & index_mask_;
        const auto word = words_[slot >> 6].load(std::memory_order_relaxed);
        const auto bit = (word >> (slot & 63)) & 1ULL;
        const auto round = static_cast<std::uint64_t>(sequence >> index_shift_);
        return bit == (round & 1ULL);
    }

    Cursor cursor_{kNone};
    std::vector<std::atomic<std::uint64_t>> words_;
    std::size_t index_mask_;
    unsigned index_shift_;
};

// ─────────────────────────────────────────────────────────────────────
//  环形缓冲
// ─────────────────────────────────────────────────────────────────────

struct ResultSlot;

/// 环形缓冲槽位：预先构造、之后原地覆盖，提交路径上没有堆分配
struct Event {
    OrderCommand order{};
    ResultSlot *slot{nullptr};
    std::uint64_t ticket{0};
    bool is_cancel{false};
    /// 发布前钩子（WAL 落盘）失败时置位，消费者据此把异常回填给提交方
    std::exception_ptr failure{};
};

class RingBuffer {
public:
    explicit RingBuffer(std::size_t size) : slots_(size), mask_(static_cast<std::size_t>(size) - 1) {}

    std::size_t size() const {
        return slots_.size();
    }

    /// 可用空位数
    Sequence free_slots(Sequence producer, Sequence rear_read) const {
        return rear_read - (producer - static_cast<Sequence>(slots_.size()));
    }

    Event &get(Sequence sequence) {
        return slots_[static_cast<std::size_t>(sequence) & mask_];
    }

private:
    std::vector<Event> slots_;
    std::size_t mask_;
};

// ─────────────────────────────────────────────────────────────────────
//  结果槽
// ─────────────────────────────────────────────────────────────────────

/// 低 3 位是状态、高位是代数号。代数号解决 ABA：
/// 槽位被复用后，上一代残留的迟到写入会因 CAS 失败被丢弃，不会污染新请求。
enum class SlotState : std::uint64_t {
    idle = 0,       // 空闲，可被认领
    in_flight = 1,  // 已认领，等待结果
    writing = 2,    // 结果线程正在独占写入
    done = 3,       // 结果就绪
    abandoned = 4,  // 提交方已放弃（超时）
    dropped = 5,    // 结果通道溢出，该请求注定超时
};
constexpr std::uint64_t kSlotStateMask = 0x7ULL;

inline std::uint64_t pack_slot(std::uint64_t ticket, SlotState state) noexcept {
    return (ticket << 3) | static_cast<std::uint64_t>(state);
}

inline SlotState slot_state_of(std::uint64_t word) noexcept {
    return static_cast<SlotState>(word & kSlotStateMask);
}

/// 结果槽：替代 promise/future 的池化槽位。
/// 池化分配 + 状态自旋，因此提交路径没有 malloc、没有引用计数、也没有 futex。
///
/// 同步提交靠 `word` 上的状态位自旋；异步提交把回调挂在 `completion` 上，
/// 由结果线程写成结果（或判定超时）时取走调用——两条路径共用同一个槽池。
struct ResultSlot {
    std::atomic<std::uint64_t> word{pack_slot(0, SlotState::idle)};
    std::chrono::steady_clock::time_point deadline{};
    std::exception_ptr error{};
    ExecutionReport execution{};
    CancelReport cancellation{};
    /// 异步等待者；非空表示这笔是异步提交
    CommandPipeline::AsyncCompletion completion{};
    /// 槽位在池中的下标（构造后不再改变），归还时无需再查表
    std::size_t self_index{0};
};

// ─────────────────────────────────────────────────────────────────────
//  有界 MPMC 队列（Vyukov）
// ─────────────────────────────────────────────────────────────────────

/// 容量必须是 2 的幂。这里用于结果槽池（归还/领取槽位索引）。
/// 单段无锁实现，生产者与消费者各自 CAS，不依赖互斥量。
template <typename T> class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t capacity) : mask_(capacity - 1), cells_(capacity) {
        for (std::size_t index = 0; index < capacity; ++index)
            cells_[index].sequence.store(static_cast<Sequence>(index), std::memory_order_relaxed);
    }

    BoundedQueue(const BoundedQueue &) = delete;
    BoundedQueue &operator=(const BoundedQueue &) = delete;

    /// 入队成功时会把 value 移走；失败时 value 保持原样，便于调用方走降级路径
    bool try_push(T &value) {
        auto position = enqueue_pos_.value.load(std::memory_order_relaxed);
        Cell *cell = nullptr;
        while (true) {
            cell = &cells_[static_cast<std::size_t>(position) & mask_];
            const auto state = cell->sequence.load(std::memory_order_acquire);
            const auto difference = state - position;
            if (difference == 0) {
                if (enqueue_pos_.value.compare_exchange_weak(position, position + 1,
                                                             std::memory_order_relaxed))
                    break;
            } else if (difference < 0) {
                return false; // 满
            } else {
                position = enqueue_pos_.value.load(std::memory_order_relaxed);
            }
        }
        cell->value = std::move(value);
        cell->sequence.store(position + 1, std::memory_order_release);
        return true;
    }

    std::optional<T> try_pop() {
        auto position = dequeue_pos_.value.load(std::memory_order_relaxed);
        Cell *cell = nullptr;
        while (true) {
            cell = &cells_[static_cast<std::size_t>(position) & mask_];
            const auto state = cell->sequence.load(std::memory_order_acquire);
            const auto difference = state - (position + 1);
            if (difference == 0) {
                if (dequeue_pos_.value.compare_exchange_weak(position, position + 1,
                                                             std::memory_order_relaxed))
                    break;
            } else if (difference < 0) {
                return std::nullopt; // 空
            } else {
                position = dequeue_pos_.value.load(std::memory_order_relaxed);
            }
        }
        auto value = std::move(cell->value);
        cell->sequence.store(position + static_cast<Sequence>(mask_) + 1, std::memory_order_release);
        return value;
    }

private:
    struct Cell {
        std::atomic<Sequence> sequence{0};
        T value{};
    };

    std::size_t mask_;
    std::vector<Cell> cells_;
    CachePadded<std::atomic<Sequence>> enqueue_pos_{0};
    CachePadded<std::atomic<Sequence>> dequeue_pos_{0};
};

// ─────────────────────────────────────────────────────────────────────
//  单生产者单消费者环（双游标形式）
// ─────────────────────────────────────────────────────────────────────

/// 结果通道用它实现：撮合线程是唯一生产者、结果线程是唯一消费者。
/// 两个游标就能精确表达"是否已满"，因此容量为 1 也成立
/// （上面的 MPMC 队列隐含要求容量 >= 2，不适用于容量 1 的配置）。
template <typename T> class SpscRing {
public:
    explicit SpscRing(std::size_t capacity)
        : capacity_(capacity), mask_(capacity - 1), slots_(capacity) {}

    SpscRing(const SpscRing &) = delete;
    SpscRing &operator=(const SpscRing &) = delete;

    /// 仅允许单一线程调用（生产者）。失败时 value 不被移走
    bool try_push(T &value) {
        const auto published = published_.value.load(std::memory_order_relaxed);
        const auto consumed = consumed_.value.load(std::memory_order_acquire);
        if (static_cast<std::size_t>(published - consumed) >= capacity_) return false;
        slots_[static_cast<std::size_t>(published) & mask_] = std::move(value);
        published_.value.store(published + 1, std::memory_order_release);
        return true;
    }

    /// 仅允许单一线程调用（消费者）
    std::optional<T> try_pop() {
        const auto consumed = consumed_.value.load(std::memory_order_relaxed);
        const auto published = published_.value.load(std::memory_order_acquire);
        if (consumed == published) return std::nullopt;
        T value = std::move(slots_[static_cast<std::size_t>(consumed) & mask_]);
        consumed_.value.store(consumed + 1, std::memory_order_release);
        return value;
    }

private:
    std::size_t capacity_;
    std::size_t mask_;
    std::vector<T> slots_;
    CachePadded<std::atomic<Sequence>> published_{0};
    CachePadded<std::atomic<Sequence>> consumed_{0};
};

// ─────────────────────────────────────────────────────────────────────
//  自适应等待
// ─────────────────────────────────────────────────────────────────────

/// 先自旋、再停靠。停靠最多等 1ms 就返回复查，因此即使漏掉一次唤醒也不会卡死。
class Waiter {
public:
    void wake_all() {
        if (waiters_.value.load(std::memory_order_relaxed) == 0) return;
        {
            std::lock_guard guard(mutex_);
        }
        ready_.notify_all();
    }

    /// 短暂停靠一次；返回后由调用方重新检查条件
    void park_once() {
        std::unique_lock lock(mutex_);
        waiters_.value.fetch_add(1, std::memory_order_relaxed);
        ready_.wait_for(lock, std::chrono::milliseconds(1));
        waiters_.value.fetch_sub(1, std::memory_order_relaxed);
    }

private:
    std::mutex mutex_;
    std::condition_variable ready_;
    CachePadded<std::atomic<std::uint32_t>> waiters_{0};
};

} // namespace

// ═════════════════════════════════════════════════════════════════════
//  流水线实现
// ═════════════════════════════════════════════════════════════════════

class CommandPipeline::Impl {
public:
    Impl(PipelineSettings pipeline_settings, OrderProcessor place, CancelProcessor cancel,
         OrderResultProcessor place_result, CancelResultProcessor cancel_result,
         DroppedOrderResultProcessor dropped_order_result, BeforePublish before_publish)
        : settings_(std::move(pipeline_settings)), process_order_(std::move(place)),
          process_cancel_(std::move(cancel)), process_order_result_(std::move(place_result)),
          process_cancel_result_(std::move(cancel_result)),
          dropped_order_result_(std::move(dropped_order_result)),
          before_publish_(std::move(before_publish)),
          channel_capacity_(std::max<std::size_t>(settings_.command_channel_capacity, 1)),
          result_capacity_(normalize_power_of_two(settings_.result_channel_capacity)),
          ring_size_(normalize_power_of_two(settings_.ring_buffer_size)),
          slot_capacity_(normalize_power_of_two(channel_capacity_ + result_capacity_ + 512)),
          ring_(ring_size_), slots_(slot_capacity_), free_slots_(slot_capacity_),
          results_(result_capacity_) {
        // 结果槽池满载初始化：此后提交路径不再分配内存
        for (std::size_t index = 0; index < slot_capacity_; ++index) {
            slots_[index].self_index = index;
            free_slots_.try_push(index);
        }

        if (settings_.producer_type == ProducerType::multi) {
            multi_publisher_barrier_ = std::make_unique<MultiProducerBarrier>(ring_size_);
            publisher_barrier_ = multi_publisher_barrier_.get();
        } else {
            publisher_barrier_ = &single_publisher_barrier_;
            // 初始时整条环路都空着
            clear_of_consumers_ = static_cast<Sequence>(ring_size_) - 1;
            dispatcher_ = std::thread([this] { dispatch(); });
        }
        consumer_ = std::thread([this] { consume(); });
        result_consumer_ = std::thread([this] { consume_results(); });
    }

    ~Impl() {
        // 1) 停止接受新命令，唤醒被入口背压卡住的提交方
        accepting_.value.store(false, std::memory_order_release);
        channel_not_empty_.notify_all();
        channel_not_full_.notify_all();
        slot_waiter_.wake_all();

        // 2) 排空入口队列（单生产者模式）
        if (dispatcher_.joinable()) dispatcher_.join();

        // 3) 告诉消费者后面没有事件了
        shutdown_sequence_.value.store(published_end(), std::memory_order_release);
        consumer_waiter_.wake_all();
        producer_waiter_.wake_all();
        if (consumer_.joinable()) consumer_.join();

        // 4) 排空结果通道与待超时队列
        results_finished_.value.store(true, std::memory_order_release);
        result_waiter_.wake_all();
        if (result_consumer_.joinable()) result_consumer_.join();
    }

    ExecutionReport submit_order(const OrderCommand &command) {
        const auto lease = acquire_slot();
        try {
            publish(lease, command, false);
        } catch (...) {
            release_slot(lease);
            throw;
        }
        return await_execution(lease);
    }

    CancelReport submit_cancel(UserId uid, OrderId order_id, SymbolId symbol) {
        OrderCommand command;
        command.uid = uid;
        command.order_id = order_id;
        command.symbol = symbol;
        const auto lease = acquire_slot();
        try {
            publish(lease, command, true);
        } catch (...) {
            release_slot(lease);
            throw;
        }
        return await_cancel(lease);
    }

    void submit_order_async(const OrderCommand &command, AsyncCompletion completion) {
        submit_async(command, false, std::move(completion));
    }

    void submit_cancel_async(UserId uid, OrderId order_id, SymbolId symbol,
                             AsyncCompletion completion) {
        OrderCommand command;
        command.uid = uid;
        command.order_id = order_id;
        command.symbol = symbol;
        submit_async(command, true, std::move(completion));
    }

    const PipelineSettings &settings() const {
        return settings_;
    }

    bool available() const {
        return accepting_.value.load(std::memory_order_acquire) &&
               !results_finished_.value.load(std::memory_order_acquire);
    }

private:
    struct PendingCommand {
        OrderCommand order{};
        ResultSlot *slot{nullptr};
        std::uint64_t ticket{0};
        bool is_cancel{false};
    };

    struct ResultEntry {
        OrderCommand order{};
        ResultSlot *slot{nullptr};
        std::uint64_t ticket{0};
        bool is_cancel{false};
        ExecutionReport execution{};
        CancelReport cancellation{};
        std::exception_ptr error{};
    };

    struct DroppedEntry {
        OrderCommand order{};
        ResultSlot *slot{nullptr};
        std::uint64_t ticket{0};
        bool is_cancel{false};
        /// 入队时快照的超时时刻（槽位可能已被复用，不能事后回读）
        std::chrono::steady_clock::time_point deadline{};
    };

    struct SlotLease {
        std::size_t index{0};
        ResultSlot *slot{nullptr};
        std::uint64_t ticket{0};
    };

    /// 异步在途的到期登记：结果线程按提交顺序（截止时刻单调不减）从队头收割。
    /// 结果先到的项不需要撤销——收割时靠"槽位代号 + 状态"比对自然跳过。
    struct AsyncDeadline {
        std::chrono::steady_clock::time_point deadline{};
        std::size_t index{0};
        std::uint64_t ticket{0};
    };

    // ── 异步提交与结果转交 ───────────────────────────────────────────

    /// 异步提交：抢槽 → 挂回调 → 发布 → 登记到期时刻，然后立刻返回。
    /// 谁来了结由流水线决定：结果线程写结果、到期判超时、或发布失败当场回填。
    void submit_async(const OrderCommand &command, bool is_cancel, AsyncCompletion completion) {
        const auto lease = acquire_slot();
        lease.slot->completion = std::move(completion);
        try {
            publish(lease, command, is_cancel);
        } catch (...) {
            // 停机 / 发布失败：命令没有进入撮合，异常当场回填给提交方
            auto stored = std::move(lease.slot->completion);
            release_slot(lease);
            if (stored) stored(CoreReply{std::nullopt, std::nullopt, std::current_exception()});
            return;
        }
        async_pending_.value.fetch_add(1, std::memory_order_release);
        {
            std::lock_guard guard(pending_mutex_);
            async_deadlines_.push_back(AsyncDeadline{lease.slot->deadline, lease.index, lease.ticket});
        }
        result_waiter_.wake_all();
    }

    /// 结束一笔异步请求：先摘回调、再还槽位、最后调用。
    /// 回调可能在撮合线程或结果线程上执行；槽位在回调之前归还，但回调对象已先行
    /// 移走，因此不会与下一个占用该槽位的请求竞争。
    void finish_async(ResultSlot &slot, std::uint64_t ticket, CoreReply reply) {
        auto completion = std::move(slot.completion);
        slot.completion = AsyncCompletion{};
        release_slot_at(slot, ticket);
        async_pending_.value.fetch_sub(1, std::memory_order_release);
        if (completion) completion(std::move(reply));
    }

    // ── 结果槽生命周期 ───────────────────────────────────────────────

    SlotLease acquire_slot() {
        std::size_t index = 0;
        auto spins = kSpinWhileFull;
        while (true) {
            if (auto popped = free_slots_.try_pop()) {
                index = *popped;
                break;
            }
            if (spins > 0) {
                --spins;
                spin_loop_hint();
            } else {
                slot_waiter_.park_once();
            }
        }
        auto &slot = slots_[index];
        const auto ticket = ticket_counter_.value.fetch_add(1, std::memory_order_relaxed) + 1;
        slot.error = nullptr;
        slot.cancellation = CancelReport{};
        slot.completion = AsyncCompletion{};
        slot.deadline = std::chrono::steady_clock::now() + settings_.execute_timeout;
        slot.word.store(pack_slot(ticket, SlotState::in_flight), std::memory_order_release);
        return SlotLease{index, &slot, ticket};
    }

    void release_slot(const SlotLease &lease) {
        lease.slot->completion = AsyncCompletion{};
        release_slot_at(*lease.slot, lease.ticket);
    }

    /// 只归还槽位（回调对象的生命周期由调用方掌握）。槽位自带池内下标，无需 lease。
    void release_slot_at(ResultSlot &slot, std::uint64_t ticket) {
        slot.word.store(pack_slot(ticket, SlotState::idle), std::memory_order_release);
        auto index = slot.self_index;
        free_slots_.try_push(index);
        slot_waiter_.wake_all();
    }

    /// 提交方等待结果：先自旋，超时则放弃；放弃与结果写入用同一代号 CAS 决出胜负
    ExecutionReport await_execution(const SlotLease &lease) {
        auto &slot = *lease.slot;
        auto spins = kSpinBeforePark;
        while (true) {
            const auto word = slot.word.load(std::memory_order_acquire);
            const auto state = slot_state_of(word);
            if (state == SlotState::done) {
                if (slot.error) {
                    const auto error = slot.error;
                    release_slot(lease);
                    std::rethrow_exception(error);
                }
                auto report = std::move(slot.execution);
                release_slot(lease);
                return report;
            }
            if (state == SlotState::dropped || state == SlotState::abandoned) {
                release_slot(lease);
                throw CoreTimeout{};
            }
            if (state == SlotState::in_flight && std::chrono::steady_clock::now() >= slot.deadline) {
                auto expected = word;
                if (slot.word.compare_exchange_strong(
                        expected, pack_slot(lease.ticket, SlotState::abandoned),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    release_slot(lease);
                    throw CoreTimeout{};
                }
                continue;
            }
            if (spins > 0) {
                --spins;
                spin_loop_hint();
            } else {
                slot_waiter_.park_once();
            }
        }
    }

    CancelReport await_cancel(const SlotLease &lease) {
        auto &slot = *lease.slot;
        auto spins = kSpinBeforePark;
        while (true) {
            const auto word = slot.word.load(std::memory_order_acquire);
            const auto state = slot_state_of(word);
            if (state == SlotState::done) {
                if (slot.error) {
                    const auto error = slot.error;
                    release_slot(lease);
                    std::rethrow_exception(error);
                }
                auto report = std::move(slot.cancellation);
                release_slot(lease);
                return report;
            }
            if (state == SlotState::dropped || state == SlotState::abandoned) {
                release_slot(lease);
                throw CoreTimeout{};
            }
            if (state == SlotState::in_flight && std::chrono::steady_clock::now() >= slot.deadline) {
                auto expected = word;
                if (slot.word.compare_exchange_strong(
                        expected, pack_slot(lease.ticket, SlotState::abandoned),
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
                    release_slot(lease);
                    throw CoreTimeout{};
                }
                continue;
            }
            if (spins > 0) {
                --spins;
                spin_loop_hint();
            } else {
                slot_waiter_.park_once();
            }
        }
    }

    // ── 发布侧 ───────────────────────────────────────────────────────

    /// 生产侧结束位置的标记（生产者析构时写入的停机序号）
    Sequence published_end() const {
        if (multi_publisher_barrier_) return multi_publisher_barrier_->cursor_position() + 1;
        return single_publisher_barrier_.get_after(0) + 1;
    }

    void publish(const SlotLease &lease, const OrderCommand &command, bool is_cancel) {
        if (!accepting_.value.load(std::memory_order_acquire)) throw CoreUnavailable{};
        if (multi_publisher_barrier_) {
            publish_direct(lease, command, is_cancel);
        } else {
            publish_queued(lease, command, is_cancel);
        }
    }

    /// 单生产者模式：命令先进有界入口队列（背压点），由唯一发布线程批量写入环形缓冲。
    /// 这条路径对应"命令通道 + 单个撮合任务"的分工，接入层不会被撮合阻塞。
    void publish_queued(const SlotLease &lease, const OrderCommand &command, bool is_cancel) {
        std::unique_lock lock(channel_mutex_);
        channel_not_full_.wait(lock, [this] {
            return channel_.size() < channel_capacity_ || !accepting_.value.load(std::memory_order_acquire);
        });
        if (!accepting_.value.load(std::memory_order_acquire)) throw CoreUnavailable{};
        // 排队时间不计入超时：入队成功后才开始计时
        lease.slot->deadline = std::chrono::steady_clock::now() + settings_.execute_timeout;
        channel_.push_back(PendingCommand{command, lease.slot, lease.ticket, is_cancel});
        channel_size_.value.store(channel_.size(), std::memory_order_release);
        // 发布线程通常正在自旋，只有它确实停靠了才需要进内核唤醒
        const bool parked = dispatcher_parked_.value.load(std::memory_order_relaxed) != 0;
        lock.unlock();
        if (parked) channel_not_empty_.notify_one();
    }

    /// 多生产者模式：调用线程自己 CAS 抢序号并直接发布，不经过入口队列
    void publish_direct(const SlotLease &lease, const OrderCommand &command, bool is_cancel) {
        auto &barrier = *multi_publisher_barrier_;
        Sequence claimed = kNone;
        auto spins = kSpinWhileFull;
        while (true) {
            const auto current = barrier.cursor_position();
            const auto next = current + 1;
            if (multi_clear_of_consumers_.value.load(std::memory_order_relaxed) < next) {
                // 缓存的"消费者已越过"水位不够，重新读一次消费者游标
                const auto rear = consumer_cursor_.relaxed_value();
                const auto free = ring_.free_slots(current, rear);
                if (free < 1) {
                    if (!accepting_.value.load(std::memory_order_acquire)) throw CoreUnavailable{};
                    if (spins > 0) {
                        --spins;
                        spin_loop_hint();
                    } else {
                        producer_waiter_.park_once();
                    }
                    continue;
                }
                std::atomic_thread_fence(std::memory_order_acquire);
                multi_clear_of_consumers_.value.store(current + free, std::memory_order_release);
                continue;
            }
            if (!barrier.try_claim(claimed)) continue; // 别的生产者先抢到了，重试
            break;
        }

        auto &event = ring_.get(claimed);
        event.order = command;
        event.slot = lease.slot;
        event.ticket = lease.ticket;
        event.is_cancel = is_cancel;
        event.failure = nullptr;
        lease.slot->deadline = std::chrono::steady_clock::now() + settings_.execute_timeout;
        run_before_publish(claimed, event);
        barrier.publish(claimed);
        consumer_waiter_.wake_all();
    }

    /// 发布前钩子（WAL 先写后执行）。多生产者模式下额外保序：
    /// 让落盘顺序与环形缓冲序号一致，否则重放出来的撮合顺序会和当时不一致。
    void run_before_publish(Sequence sequence, Event &event) {
        if (!before_publish_) return;
        if (multi_publisher_barrier_ && wal_next_.value.load(std::memory_order_acquire) != sequence) {
            auto spins = kSpinWhileFull;
            while (wal_next_.value.load(std::memory_order_acquire) != sequence) {
                if (spins > 0) {
                    --spins;
                    spin_loop_hint();
                } else {
                    producer_waiter_.park_once();
                }
            }
        }
        try {
            before_publish_(event.order, event.is_cancel);
        } catch (...) {
            // 落盘失败：命令不进入撮合，但序号必须照常推进，异常回填给提交方
            event.failure = std::current_exception();
        }
        if (multi_publisher_barrier_) {
            wal_next_.value.store(sequence + 1, std::memory_order_release);
            producer_waiter_.wake_all();
        }
    }

    /// 单生产者发布线程：一次取一批、一次发布一批
    void dispatch() {
        std::vector<PendingCommand> batch;
        auto spins = kSpinBeforePark;
        while (true) {
            // 先自旋等队列有活（高负载下永不进内核），长时间空闲才停靠在条件变量上
            if (channel_size_.value.load(std::memory_order_acquire) == 0) {
                if (spins > 0) {
                    --spins;
                    spin_loop_hint();
                    if (!accepting_.value.load(std::memory_order_acquire)) spins = 0;
                    continue;
                }
            } else {
                spins = kSpinBeforePark;
            }

            batch.clear();
            {
                std::unique_lock lock(channel_mutex_);
                if (channel_.empty() && !accepting_.value.load(std::memory_order_acquire)) break;
                if (channel_.empty()) {
                    // 停靠前先登记"将要睡"，避免与 push 侧的通知竞态
                    dispatcher_parked_.value.fetch_add(1, std::memory_order_seq_cst);
                    channel_not_empty_.wait(lock, [this] {
                        return !channel_.empty() || !accepting_.value.load(std::memory_order_acquire);
                    });
                    dispatcher_parked_.value.fetch_sub(1, std::memory_order_seq_cst);
                    if (channel_.empty() && !accepting_.value.load(std::memory_order_acquire)) break;
                }
                const auto take = std::min(channel_.size(), channel_capacity_);
                batch.reserve(take);
                for (std::size_t index = 0; index < take; ++index) {
                    batch.push_back(std::move(channel_.front()));
                    channel_.pop_front();
                }
                channel_size_.value.store(channel_.size(), std::memory_order_release);
            }
            channel_not_full_.notify_all();
            spins = kSpinBeforePark;
            if (batch.empty()) continue;
            publish_batch(batch);
        }
    }

    void publish_batch(std::vector<PendingCommand> &batch) {
        std::size_t offset = 0;
        while (offset < batch.size()) {
            const auto wanted = batch.size() - offset;
            auto spins = kSpinWhileFull;
            std::size_t affordable = 0;
            while ((affordable = single_claim_available(wanted)) == 0) {
                if (spins > 0) {
                    --spins;
                    spin_loop_hint();
                } else {
                    producer_waiter_.park_once();
                }
            }
            const auto first = written_;
            const auto last = first + static_cast<Sequence>(affordable) - 1;
            for (Sequence sequence = first; sequence <= last; ++sequence) {
                auto &pending = batch[offset++];
                auto &event = ring_.get(sequence);
                event.order = std::move(pending.order);
                event.slot = pending.slot;
                event.ticket = pending.ticket;
                event.is_cancel = pending.is_cancel;
                event.failure = nullptr;
                run_before_publish(sequence, event);
            }
            written_ = last + 1;
            // 整批只发布一次：消费者一次就能看到这一段的全部事件
            single_publisher_barrier_.publish(last);
            consumer_waiter_.wake_all();
        }
    }

    /// 单生产者可直接推进序号，只需用缓存水位判断消费者是否已经越过
    std::size_t single_claim_available(std::size_t wanted) {
        const auto last_published = written_ - 1;
        const auto target = written_ + static_cast<Sequence>(wanted) - 1;
        if (clear_of_consumers_ < target) {
            const auto rear = consumer_cursor_.relaxed_value();
            const auto free = ring_.free_slots(last_published, rear);
            if (free <= 0) return 0;
            std::atomic_thread_fence(std::memory_order_acquire);
            clear_of_consumers_ = last_published + free;
        }
        const auto usable = clear_of_consumers_ - last_published;
        return static_cast<std::size_t>(std::min<Sequence>(usable, static_cast<Sequence>(wanted)));
    }

    // ── 消费侧（撮合线程）───────────────────────────────────────────

    void consume() {
        Sequence read = 0;
        while (true) {
            const auto available = wait_for_events(read);
            if (available == kNone) break;
            for (; read <= available; ++read) process_event(ring_.get(read), read == available);
            // 一批处理完才写一次消费者游标
            consumer_cursor_.store(read - 1);
            producer_waiter_.wake_all();
        }
    }

    /// 返回可用上限，kNone 表示生产侧已停机
    Sequence wait_for_events(Sequence sequence) {
        auto available = publisher_barrier_->get_after(sequence);
        auto spins = kSpinBeforePark;
        while (available < sequence) {
            if (shutdown_sequence_.value.load(std::memory_order_acquire) == sequence) return kNone;
            switch (settings_.wait_strategy) {
            case WaitStrategy::busy_spin:
                break; // 纯自旋
            case WaitStrategy::busy_spin_hint:
                spin_loop_hint();
                break;
            case WaitStrategy::yielding:
                std::this_thread::yield();
                break;
            case WaitStrategy::sleeping:
                std::this_thread::sleep_for(std::chrono::microseconds(100));
                break;
            case WaitStrategy::blocking:
                if (spins > 0) {
                    --spins;
                    spin_loop_hint();
                } else {
                    consumer_waiter_.park_once();
                }
                break;
            }
            available = publisher_barrier_->get_after(sequence);
        }
        std::atomic_thread_fence(std::memory_order_acquire);
        return available;
    }

    void process_event(Event &event, bool end_of_batch) {
        (void)end_of_batch; // 结果侧无需批量提交，保留批次标志以便将来扩展
        ResultEntry entry;
        entry.order = std::move(event.order);
        entry.slot = event.slot;
        entry.ticket = event.ticket;
        entry.is_cancel = event.is_cancel;
        entry.error = event.failure;
        if (!entry.error) {
            try {
                if (entry.is_cancel) {
                    entry.cancellation = process_cancel_(entry.order.uid, entry.order.order_id,
                                                         entry.order.symbol);
                } else {
                    entry.execution = process_order_(entry.order);
                }
            } catch (...) {
                entry.error = std::current_exception();
            }
        }
        const bool needs_result_stage = entry.is_cancel ? static_cast<bool>(process_cancel_result_)
                                                       : static_cast<bool>(process_order_result_);
        if (entry.error || !needs_result_stage) {
            complete(entry); // 没有记账回调：撮合线程直接回填结果
            return;
        }
        if (results_.try_push(entry)) {
            result_waiter_.wake_all();
        } else {
            drop(std::move(entry));
        }
    }

    /// 把结果写回槽位。CAS 失败说明提交方已经放弃，结果丢弃（但记账已发生）
    void complete(ResultEntry &entry) {
        auto &slot = *entry.slot;
        auto expected = pack_slot(entry.ticket, SlotState::in_flight);
        if (!slot.word.compare_exchange_strong(expected, pack_slot(entry.ticket, SlotState::writing),
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
            return;
        }
        slot.error = entry.error;
        if (entry.is_cancel) {
            slot.cancellation = std::move(entry.cancellation);
        } else {
            slot.execution = std::move(entry.execution);
        }
        if (!slot.completion) {
            // 同步等待者：置位后由提交方自旋 / 停靠取走
            slot.word.store(pack_slot(entry.ticket, SlotState::done), std::memory_order_release);
            slot_waiter_.wake_all();
            return;
        }
        // 异步等待者：结果就地转交，槽位立即归还，没有任何人在自旋
        CoreReply reply;
        if (entry.error) {
            reply.error = entry.error;
        } else if (entry.is_cancel) {
            reply.cancellation = std::move(slot.cancellation);
        } else {
            reply.execution = std::move(slot.execution);
        }
        finish_async(slot, entry.ticket, std::move(reply));
    }

    /// 结果通道溢出：记一条告警，等提交方自己超时，同时回调 dropped 钩子
    void drop(ResultEntry &&entry) {
        const auto order_id = entry.order.order_id;
        const auto deadline = entry.slot->deadline;
        {
            std::lock_guard guard(pending_mutex_);
            dropped_.push_back(DroppedEntry{std::move(entry.order), entry.slot, entry.ticket,
                                            entry.is_cancel, deadline});
        }
        dropped_count_.value.fetch_add(1, std::memory_order_release);
        const auto message = "结果通道已满，丢弃结果 order_id=" + std::to_string(order_id);
        log_message("warn", message.c_str(), "sim.pipeline");
        result_waiter_.wake_all();
    }

    // ── 结果线程 ────────────────────────────────────────────────────

    void consume_results() {
        auto spins = kSpinBeforePark;
        while (true) {
            bool progressed = false;
            if (auto entry = results_.try_pop()) {
                apply_result(*entry);
                progressed = true;
            }
            if (process_expired_dropped()) progressed = true;
            if (process_expired_async()) progressed = true;
            if (progressed) {
                spins = kSpinBeforePark;
                continue;
            }
            if (results_finished_.value.load(std::memory_order_acquire) &&
                dropped_count_.value.load(std::memory_order_acquire) == 0) {
                return;
            }
            if (spins > 0) {
                --spins;
                spin_loop_hint();
            } else {
                result_waiter_.park_once();
            }
        }
    }

    /// 记账回调必须在唤醒提交方之前跑完：HTTP 应答返回时注册表/余额必须已就绪
    void apply_result(ResultEntry &entry) {
        if (!entry.error) {
            try {
                if (entry.is_cancel) {
                    if (process_cancel_result_) {
                        process_cancel_result_(entry.order.uid, entry.order.order_id, entry.order.symbol,
                                               entry.cancellation);
                    }
                } else if (process_order_result_) {
                    process_order_result_(entry.order, entry.execution);
                }
            } catch (...) {
                entry.error = std::current_exception();
            }
        }
        complete(entry);
    }

    bool process_expired_dropped() {
        if (dropped_count_.value.load(std::memory_order_acquire) == 0) return false;
        std::vector<DroppedEntry> expired;
        {
            std::lock_guard guard(pending_mutex_);
            const auto now = std::chrono::steady_clock::now();
            while (!dropped_.empty() && now >= dropped_.front().deadline) {
                expired.push_back(std::move(dropped_.front()));
                dropped_.pop_front();
            }
        }
        if (expired.empty()) return false;
        dropped_count_.value.fetch_sub(expired.size(), std::memory_order_acq_rel);
        for (auto &entry : expired) {
            if (!entry.is_cancel && dropped_order_result_) dropped_order_result_(entry.order);
            auto expected = pack_slot(entry.ticket, SlotState::in_flight);
            if (entry.slot->word.compare_exchange_strong(
                    expected, pack_slot(entry.ticket, SlotState::dropped), std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                if (entry.slot->completion) {
                    CoreReply reply;
                    reply.error = std::make_exception_ptr(CoreTimeout{});
                    finish_async(*entry.slot, entry.ticket, std::move(reply));
                } else {
                    slot_waiter_.wake_all();
                }
            }
        }
        return true;
    }

    /// 收割到期的异步登记：判超时、还槽位、回调 CoreTimeout。
    /// 结果线程停靠上限是 1ms，因此这里不需要额外的定时线程。
    bool process_expired_async() {
        if (async_pending_.value.load(std::memory_order_acquire) == 0) return false;
        std::deque<AsyncDeadline> due;
        {
            std::lock_guard guard(pending_mutex_);
            const auto now = std::chrono::steady_clock::now();
            while (!async_deadlines_.empty() && async_deadlines_.front().deadline <= now) {
                due.push_back(async_deadlines_.front());
                async_deadlines_.pop_front();
            }
        }
        if (due.empty()) return false;
        for (const auto &entry : due) {
            auto &slot = slots_[entry.index];
            auto expected = pack_slot(entry.ticket, SlotState::in_flight);
            if (!slot.word.compare_exchange_strong(expected,
                                                   pack_slot(entry.ticket, SlotState::abandoned),
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                continue; // 结果先到（或槽位已复用）：这笔已经了结，不重复回调
            }
            CoreReply reply;
            reply.error = std::make_exception_ptr(CoreTimeout{});
            finish_async(slot, entry.ticket, std::move(reply));
        }
        return true;
    }

    // ── 成员 ────────────────────────────────────────────────────────

    PipelineSettings settings_;
    OrderProcessor process_order_;
    CancelProcessor process_cancel_;
    OrderResultProcessor process_order_result_;
    CancelResultProcessor process_cancel_result_;
    DroppedOrderResultProcessor dropped_order_result_;
    BeforePublish before_publish_;

    std::size_t channel_capacity_;
    std::size_t result_capacity_;
    std::size_t ring_size_;
    std::size_t slot_capacity_;

    RingBuffer ring_;
    Cursor consumer_cursor_{kNone};
    SingleProducerBarrier single_publisher_barrier_;
    std::unique_ptr<MultiProducerBarrier> multi_publisher_barrier_;
    Barrier *publisher_barrier_{nullptr};
    Sequence written_{0};
    Sequence clear_of_consumers_{0};
    CachePadded<std::atomic<Sequence>> multi_clear_of_consumers_{0};
    CachePadded<std::atomic<Sequence>> shutdown_sequence_{kNone};
    CachePadded<std::atomic<Sequence>> wal_next_{0};
    CachePadded<std::atomic<std::uint64_t>> ticket_counter_{0};
    CachePadded<std::atomic_bool> accepting_{true};
    CachePadded<std::atomic_bool> results_finished_{false};
    CachePadded<std::atomic<std::uint64_t>> dropped_count_{0};

    std::vector<ResultSlot> slots_;
    BoundedQueue<std::size_t> free_slots_;
    SpscRing<ResultEntry> results_;
    std::deque<DroppedEntry> dropped_;
    /// 异步在途的到期登记（提交侧 push，结果线程 pop）
    std::deque<AsyncDeadline> async_deadlines_;
    /// 保护 dropped_ 与 async_deadlines_
    std::mutex pending_mutex_;
    /// 异步在途计数：为 0 时结果线程直接跳过到期扫描
    CachePadded<std::atomic<std::uint64_t>> async_pending_{0};

    std::deque<PendingCommand> channel_;
    std::mutex channel_mutex_;
    std::condition_variable channel_not_empty_;
    std::condition_variable channel_not_full_;
    /// 入口队列深度（无锁快照，供发布线程自旋检查，避免每笔都抢 channel_mutex_）
    CachePadded<std::atomic<std::size_t>> channel_size_{0};
    /// 已停靠的发布线程数：为 0 时提交方可以跳过条件变量通知
    CachePadded<std::atomic<std::uint32_t>> dispatcher_parked_{0};

    Waiter slot_waiter_;
    Waiter consumer_waiter_;
    Waiter producer_waiter_;
    Waiter result_waiter_;

    std::thread dispatcher_;
    std::thread consumer_;
    std::thread result_consumer_;
};

CommandPipeline::CommandPipeline(PipelineSettings settings, OrderProcessor order_processor,
                                 CancelProcessor cancel_processor,
                                 OrderResultProcessor order_result_processor,
                                 CancelResultProcessor cancel_result_processor,
                                 DroppedOrderResultProcessor dropped_order_result_processor,
                                 BeforePublish before_publish)
    : impl_(std::make_unique<Impl>(settings, std::move(order_processor), std::move(cancel_processor),
                                   std::move(order_result_processor),
                                   std::move(cancel_result_processor),
                                   std::move(dropped_order_result_processor),
                                   std::move(before_publish))) {}

CommandPipeline::~CommandPipeline() = default;

ExecutionReport CommandPipeline::submit_order(const OrderCommand &command) {
    return impl_->submit_order(command);
}

CancelReport CommandPipeline::submit_cancel(UserId uid, OrderId order_id, SymbolId symbol) {
    return impl_->submit_cancel(uid, order_id, symbol);
}

void CommandPipeline::submit_order_async(const OrderCommand &command, AsyncCompletion completion) {
    impl_->submit_order_async(command, std::move(completion));
}

void CommandPipeline::submit_cancel_async(UserId uid, OrderId order_id, SymbolId symbol,
                                          AsyncCompletion completion) {
    impl_->submit_cancel_async(uid, order_id, symbol, std::move(completion));
}

const PipelineSettings &CommandPipeline::settings() const {
    return impl_->settings();
}

bool CommandPipeline::available() const {
    return impl_->available();
}

namespace {

std::size_t parse_size(const std::string &value, const std::string &key, std::size_t fallback) {
    if (value.empty()) return fallback;
    std::size_t result{};
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || result == 0)
        throw std::runtime_error("撮合配置值非法: " + key);
    return result;
}

} // namespace

PipelineSettings parse_pipeline_settings(
    const std::function<std::string(const std::string &, const std::string &)> &get_value,
    const std::string &market_name) {
    const auto prefix = market_name + ".matcher.core.";
    PipelineSettings settings;
    settings.ring_buffer_size = parse_size(get_value(prefix + "ring_buffer_size", ""),
                                           prefix + "ring_buffer_size", settings.ring_buffer_size);
    settings.matching_engines_num = parse_size(get_value(prefix + "matching_engines_num", ""),
                                               prefix + "matching_engines_num",
                                               settings.matching_engines_num);
    settings.risk_engines_num = parse_size(get_value(prefix + "risk_engines_num", ""),
                                            prefix + "risk_engines_num", settings.risk_engines_num);
    if (!std::has_single_bit(settings.matching_engines_num) ||
        !std::has_single_bit(settings.risk_engines_num))
        throw std::runtime_error("matching_engines_num 和 risk_engines_num 必须是 2 的幂");
    if (!std::has_single_bit(settings.ring_buffer_size))
        throw std::runtime_error("ring_buffer_size 必须是 2 的幂");
    const auto producer = get_value(prefix + "producer_type", "Single");
    if (producer == "Single") settings.producer_type = ProducerType::single;
    else if (producer == "Multi") settings.producer_type = ProducerType::multi;
    else throw std::runtime_error("未知 producer_type: " + producer + "（可选 Single/Multi）");
    if (settings.producer_type == ProducerType::multi && settings.ring_buffer_size < 64)
        throw std::runtime_error("Multi 类型的环形缓冲区至少需要 64 个槽位（发布位图按 64 槽一字）");

    const auto wait_strategy = get_value(prefix + "wait_strategy", "BusySpin");
    if (wait_strategy == "BusySpin") settings.wait_strategy = WaitStrategy::busy_spin;
    else if (wait_strategy == "BusySpinHint") settings.wait_strategy = WaitStrategy::busy_spin_hint;
    else if (wait_strategy == "Yielding") settings.wait_strategy = WaitStrategy::yielding;
    else if (wait_strategy == "Blocking") settings.wait_strategy = WaitStrategy::blocking;
    else if (wait_strategy == "Sleeping") settings.wait_strategy = WaitStrategy::sleeping;
    else throw std::runtime_error("未知 wait_strategy: " + wait_strategy +
                                  "（可选 BusySpin/BusySpinHint/Yielding/Blocking/Sleeping）");
    return settings;
}

} // namespace sim
