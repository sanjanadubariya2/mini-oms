#include "execution.h"

namespace oms {

OrderId Execution::send(const OrderIntent& intent, TimestampNs now) {
    // Register first: the OMS must know the order before any ACK/FILL can come back.
    const Order& order = oms_.on_new_order(intent, now);
    gateway_.send_order(order);
    ++sent_;
    return order.id;
}

}  // namespace oms
