#pragma once

// 流水线/接入层共用的异常类型。
//
// 过去这些条件用 std::runtime_error("core_timeout") 之类的字符串传递，
// 调用方靠比较 what() 来分发 HTTP 状态码——改一个字面量就会静默退化成 500。
// 这里改成独立类型，分发靠 catch 而不是字符串比较。

#include <stdexcept>

namespace sim {

/// 等待撮合结果超过 execute_timeout（HTTP 504）
class CoreTimeout : public std::runtime_error {
public:
    CoreTimeout() : std::runtime_error("core_timeout") {}
};

/// 撮合核心不可用：停机中或命令通道已关闭（HTTP 503）
class CoreUnavailable : public std::runtime_error {
public:
    CoreUnavailable() : std::runtime_error("core_unavailable") {}
};

/// 订单号重复：注册表里已有同号订单，或同一订单正在处理中（HTTP 409）
class DuplicateOrderId : public std::runtime_error {
public:
    DuplicateOrderId() : std::runtime_error("duplicate_order_id") {}
};

/// 同一订单已有撤单在途（HTTP 409）
class CancelInFlight : public std::runtime_error {
public:
    CancelInFlight() : std::runtime_error("cancel_in_flight") {}
};

} // namespace sim
