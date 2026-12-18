#pragma once

// The simulated exchange. Replays the market (on_tick), accepts orders
// (send_order) and produces ACK / FILL / REJECT reports for the OMS.
//
// Fill model (simple and stated openly):
//  - Market order: ACK, then filled in full at the touch (buy at ask, sell at bid).
//  - Limit order that crosses (buy limit >= ask, sell limit <= bid): filled
//    in full at the touch, like a market order.
//  - Limit order that doesn't cross: rests. It fills in full at its limit
//    price on the first later tick where it crosses.
//  - No queue position and no volume cap: every fill is complete.

#include "gateway.h"
#include "types.h"

#include <vector>

namespace oms {

class ExchangeSim final : public OrderGateway {
public:
    // New market data. Resting orders that now cross are filled.
    void on_tick(const Tick& t);

    void send_order(const Order& order) override;

    // Hands over every report produced since the last call, oldest first.
    std::vector<ExecReport> take_reports();

    std::size_t resting_orders() const { return resting_.size(); }

private:
    bool crosses(Side side, Price limit_px) const;
    Price touch_price(Side side) const { return side == Side::Buy ? ask_ : bid_; }
    void report(ExecType type, OrderId id, Qty qty = 0, Price px = 0);

    bool        has_market_ = false;
    Price       bid_ = 0;
    Price       ask_ = 0;
    TimestampNs now_ = 0;

    std::vector<Order>      resting_;
    std::vector<ExecReport> outbox_;
};

}  // namespace oms
