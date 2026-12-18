#pragma once

// Box 4: Execution. Turns a risk-checked intent into a real order: registers
// it with the OMS (which assigns the id) and sends it to the exchange.

#include "gateway.h"
#include "oms.h"
#include "types.h"

namespace oms {

class Execution {
public:
    Execution(OMS& oms, OrderGateway& gateway) : oms_(oms), gateway_(gateway) {}

    // Only call this with an intent that RiskGate::check() passed.
    OrderId send(const OrderIntent& intent, TimestampNs now);

    std::uint64_t sent() const { return sent_; }

private:
    OMS&          oms_;
    OrderGateway& gateway_;
    std::uint64_t sent_ = 0;
};

}  // namespace oms
