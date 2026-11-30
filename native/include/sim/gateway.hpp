#pragma once

#include "sim/matching_core.hpp"

#include <cstdint>
#include <memory>
#include <functional>
#include <string>

namespace sim {

class Gateway {
public:
    class Impl;
    using OrderProcessor = std::function<ExecutionReport(const OrderCommand&)>;
    using CancelProcessor = std::function<CancelReport(UserId, OrderId, SymbolId)>;
    Gateway(std::string protocol, std::uint16_t port, OrderProcessor order_processor,
            CancelProcessor cancel_processor);
    ~Gateway();
    void run();
    void notify_external_execution(const ExecutionReport& report);

private:
    std::string protocol_;
    std::uint16_t port_{};
    std::unique_ptr<Impl> impl_;
};

} // namespace sim
