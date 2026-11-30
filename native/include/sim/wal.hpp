#pragma once

// 预写日志（WAL）：纯追加、定长记录、自校验。
//
// 记录布局（全部小端）：
//   magic       u32   'EXSG' = 0x47535845
//   version     u16   当前为 1
//   kind        u16   WalKind
//   payload     int64[9]  按 kind 解释的字段
//   checksum    u32   payload 的 FNV-1a 32 位校验
//
// 定长记录的好处：重放时无需长度前缀，读到残缺尾部即可停止（崩溃时最后一条可能只写了一半）。
// append 内部加锁，因此多生产者模式下多个提交线程可以并发追加，落盘顺序由调用方的序号保序门决定。

#include <cstdint>
#include <cstddef>
#include <fstream>
#include <functional>
#include <mutex>
#include <string>

namespace sim {

enum class WalKind : std::uint16_t {
    add_user = 1,
    balance = 2,
    place = 3,
    cancel = 4,
};

/// 字段布局（payload[i]）：
///   add_user : [0]=uid
///   balance  : [0]=uid [1]=currency [2]=amount [3]=tid
///   place    : [0]=uid [1]=order_id [2]=symbol [3]=price [4]=reserve_price
///              [5]=size [6]=side(0=bid,1=ask) [7]=order_type [8]=expire_time
///   cancel   : [0]=uid [1]=order_id [2]=symbol
struct WalEvent {
    WalKind kind{WalKind::add_user};
    std::int64_t payload[9]{};
};

class Wal {
public:
    /// 打开（不存在则创建）追加写模式的 WAL；失败抛 std::runtime_error
    explicit Wal(const std::string &path);

    Wal(const Wal &) = delete;
    Wal &operator=(const Wal &) = delete;

    /// 追加一条记录；内部串行化
    void append(const WalEvent &event);

    /// 逐条重放；handler 返回 false 时提前结束。返回重放成功的记录数。
    std::size_t replay(const std::function<bool(const WalEvent &)> &handler) const;

    /// 文件里是否存在可识别的记录（用于区分"全新启动"和"崩溃恢复"）
    bool has_records() const;

    const std::string &path() const {
        return path_;
    }

    static constexpr std::uint32_t kMagic = 0x47535845; // 'EXSG'
    static constexpr std::uint16_t kVersion = 1;

private:
    std::string path_;
    mutable std::mutex mutex_;
    std::fstream file_;
};

} // namespace sim
