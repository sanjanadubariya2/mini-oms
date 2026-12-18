#pragma once

#include "types.h"

namespace oms {

// Where Execution sends orders. Phase 2: ExchangeSim, called directly.
// Phase 5: a TCP client that encodes the order and writes it to a socket.
// Execution doesn't change between the two.
class OrderGateway {
public:
    virtual ~OrderGateway() = default;
    virtual void send_order(const Order& order) = 0;
};

}  // namespace oms
