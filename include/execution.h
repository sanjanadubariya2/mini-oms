#pragma once

// Box 4: Execution. Turns a risk-checked intent into a real order: registers
// it with the OMS (which assigns the id) and sends it to the exchange.

#include "gateway.h"
#include "oms.h"
#include "types.h"

namespace oms {

class OrderJournal;

class Execution {
public:
    Execution(OMS& oms, OrderGateway& gateway) : oms_(oms), gateway_(gateway) {}

    // Phase 3: every new order is journalled after the OMS assigns its id and before it is sent.
    void set_journal(OrderJournal* j) { journal_ = j; }

    // Only call this with an intent that RiskEngine::check_and_reserve() passed (and reserved).
    OrderId send(const OrderIntent& intent, TimestampNs now);

    std::uint64_t sent() const { return sent_; }

private:
    OMS&          oms_;
    OrderGateway& gateway_;
    OrderJournal* journal_ = nullptr;
    std::uint64_t sent_ = 0;
};

}  // namespace oms
