#pragma once

// Box 5: OMS. Source of truth for every order's lifecycle, the net position,
// average price and P&L. Fed by ExecReports from the exchange.
//
// Order lifecycle (anything else is counted as an anomaly and ignored):
//
//   NEW --ACK--> ACKED --FILL--> PARTIALLY_FILLED --FILL--> FILLED
//    |             |                    |
//    +--REJECT-----+-------REJECT-------+--> REJECTED
//                  |                    |
//                  +------CANCELLED-----+--> CANCELLED  (remainder cancelled by the exchange)

#include "types.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace oms {

struct OmsStats {
    std::uint64_t orders    = 0;
    std::uint64_t acks      = 0;
    std::uint64_t fills     = 0;
    std::uint64_t rejects   = 0;
    std::uint64_t anomalies = 0;   // reports that broke the state machine
    std::uint64_t cancels   = 0;   // orders whose remainder the exchange cancelled
    Qty           cancelled_qty  = 0;
    Qty           bought_qty     = 0;
    Qty           sold_qty       = 0;
    Price         buy_notional   = 0;  // sum(px * qty) over buy fills
    Price         sell_notional  = 0;
};

class OMS {
public:
    // Space for this many orders and fills (fills = 0: one per order), allocated and pre-faulted,
    // so the hot path neither allocates nor page-faults. With the limit order book one order can
    // fill in several pieces. Call before the first order.
    void reserve(std::size_t orders, std::size_t fills = 0);

    // Registers a new order in state NEW and returns it with its id assigned.
    // The reference is valid until the next on_new_order().
    const Order& on_new_order(const OrderIntent& intent, TimestampNs now);

    void on_exec_report(const ExecReport& r);

    // Position and P&L, with the open position marked at `mark` (e.g. last price).
    PositionView view(Price mark) const;

    const Order* find(OrderId id) const;
    std::size_t open_orders() const;

    // Orders with a fill stamped at a later market tick than the one the order
    // was decided on: the market moved while the order was in flight.
    // Always 0 in-process; over TCP it measures latency.
    std::size_t late_fill_orders() const;
    const std::vector<Fill>& fills() const { return fills_; }
    const OmsStats& stats() const { return stats_; }

    // Columns: ts_ns,order_id,side,qty,px   (px in rupees)
    void write_fills_csv(const std::string& path) const;

private:
    void apply_fill(Side side, Qty qty, Price px);
    Qty& open_qty(Side s) { return s == Side::Buy ? open_buy_qty_ : open_sell_qty_; }
    void anomaly(const char* what, const ExecReport& r);

    Order* find_mutable(OrderId id) {
        return id >= 1 && id <= orders_.size() ? &orders_[static_cast<std::size_t>(id - 1)] : nullptr;
    }

    // Ids are 1, 2, 3, ... so an order lives at orders_[id - 1]: lookup is an
    // index, with no hashing and no per-order heap node as in a hash map.
    std::vector<Order> orders_;

    // Position. open_cost_ = what the open shares cost in total (always >= 0),
    // kept exact in paise; average price is derived from it only for display.
    Qty   position_      = 0;
    Price open_cost_     = 0;
    Price realized_pnl_  = 0;
    Qty   open_buy_qty_  = 0;
    Qty   open_sell_qty_ = 0;

    std::vector<Fill> fills_;
    OmsStats stats_;
};

}  // namespace oms
