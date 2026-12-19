#pragma once

// Box 5: OMS. Source of truth for every order's lifecycle, the net position, average price and
// P&L. Fed by ExecReports from the exchange; cancel and replace requests go through it first.
//
// Order lifecycle (docs/architecture.md §5 has the full table). Anything not listed is an
// anomaly: counted, ignored, state unchanged.
//
//            ACK              FILL (some)               FILL (rest)
//  PENDING_NEW --> WORKING ------------> PARTIALLY_FILLED -------------> FILLED
//      |             |  ^                  |  ^
//      | REJECT      |  | CANCEL_REJECT /   |  | CANCEL_REJECT / REPLACED
//      v             v  | REPLACED         v  |
//  REJECTED    PENDING_CANCEL / PENDING_REPLACE   (FILLs still apply here; a fill that
//                    |                             completes the order -> FILLED, and the
//                    | CANCELLED                   exchange's later "too late" reject is a no-op)
//                    v
//                CANCELLED   (also directly from WORKING / PARTIALLY_FILLED: IOC remainder, expiry)
//
//  any live state --connection lost / inconsistent report--> UNCERTAIN --v3 report--> resolved
//
// Risk reservation (PositionView::open_*_qty): every live order reserves its leaves;
// PENDING_CANCEL keeps them until the CANCELLED arrives; PENDING_REPLACE reserves the larger of
// the old and new leaves; UNCERTAIN keeps the worst case. Only an exchange-confirmed outcome
// releases quantity.
//
// Duplicate detection: every v3 report carries an ExecId that increases over time; a report
// whose ExecId is not newer than the order's last applied one is a duplicate and is dropped
// before any check. Reports with ExecId 0 (tests, legacy) skip this check.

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
    std::uint64_t anomalies = 0;   // reports that broke the state machine (incl. unknown orders)
    std::uint64_t cancels   = 0;   // orders that ended CANCELLED (any reason)
    Qty           cancelled_qty  = 0;
    Qty           bought_qty     = 0;
    Qty           sold_qty       = 0;
    Price         buy_notional   = 0;  // sum(px * qty) over buy fills
    Price         sell_notional  = 0;
    // Phase 2
    std::uint64_t cancel_requests   = 0;  // sent (accepted by request_cancel)
    std::uint64_t replace_requests  = 0;
    std::uint64_t requests_refused  = 0;  // request_cancel / request_replace said no (nothing sent)
    std::uint64_t replaces          = 0;  // REPLACED confirmations applied
    std::uint64_t cancel_rejects    = 0;  // CANCEL_REJECT answering a cancel
    std::uint64_t replace_rejects   = 0;  // CANCEL_REJECT answering a replace
    std::uint64_t late_rejects      = 0;  // ...of those, for an order that had already completed (expected race)
    std::uint64_t duplicate_reports = 0;  // ExecId already applied: dropped
    std::uint64_t unknown_order_reports = 0;
    std::uint64_t duplicate_submission_rejects = 0;  // exchange refused a re-used client id; original untouched
    std::uint64_t uncertain         = 0;  // transitions into UNCERTAIN
    // Phase 3: reconciliation
    std::uint64_t status_reports    = 0;  // STATUS answers applied
    std::uint64_t reconciled        = 0;  // UNCERTAIN orders resolved by a STATUS answer
    std::uint64_t not_received      = 0;  // ...of those, orders the exchange never received (now REJECTED)
    std::uint64_t status_mismatches = 0;  // STATUS disagreed with the OMS's fills: order stays UNCERTAIN
};

class OMS {
public:
    // Space for this many orders and fills (fills = 0: one per order), allocated and pre-faulted,
    // so the hot path neither allocates nor page-faults. With the limit order book one order can
    // fill in several pieces. Call before the first order.
    void reserve(std::size_t orders, std::size_t fills = 0);

    // Registers a new order in state PENDING_NEW and returns it with its id assigned.
    // The reference is valid until the next on_new_order().
    const Order& on_new_order(const OrderIntent& intent, TimestampNs now);

    // Requests. True = the state changed to PENDING_CANCEL / PENDING_REPLACE and the caller must
    // now send the request to the exchange. False = refused locally, nothing to send: the order
    // is not WORKING / PARTIALLY_FILLED (a request is already pending, it is not acked yet, or
    // it is done), or the replace terms are invalid (not a limit order, new qty <= filled,
    // price <= 0, or no change). One request per order at a time.
    bool request_cancel(OrderId id);
    bool request_replace(OrderId id, Qty new_qty, Price new_px);

    void on_exec_report(const ExecReport& r);

    // Connection to the exchange lost: every live order becomes UNCERTAIN (its reservation is
    // kept at the worst case). Returns how many.
    std::size_t mark_all_uncertain();
    std::size_t uncertain_orders() const;  // how many are UNCERTAIN now
    std::vector<OrderId> uncertain_ids() const;
    ExecId max_exec_id() const;            // highest exec id applied to any order (the resume point)

    // Position and P&L, with the open position marked at `mark` (e.g. last price).
    PositionView view(Price mark) const;

    const Order* find(OrderId id) const;
    std::size_t open_orders() const;
    std::size_t order_count() const { return orders_.size(); }  // every order ever registered

    // Orders with a fill stamped at a later market tick than the one the order
    // was decided on: the market moved while the order was in flight.
    // Always 0 in-process; over TCP it measures latency.
    std::size_t late_fill_orders() const;

    // Accounting invariants (tests; O(orders + fills)). False and a reason if any fails:
    //   open_buy/sell = sum of per-order reservations, each = what its state requires;
    //   cum_qty / cum_notional of every order = sum of its fills; 0 <= cum <= qty;
    //   bought/sold and notionals = sums over the fill log; position = bought - sold.
    bool check_invariants(std::string* why = nullptr) const;

    const std::vector<Fill>& fills() const { return fills_; }
    const OmsStats& stats() const { return stats_; }

    // Columns: ts_ns,order_id,side,qty,px   (px in rupees)
    void write_fills_csv(const std::string& path) const;

private:
    void apply_fill(Side side, Qty qty, Price px);
    void record_fill(Order& o, Qty qty, Price px, TimestampNs ts);
    Qty& open_qty(Side s) { return s == Side::Buy ? open_buy_qty_ : open_sell_qty_; }
    static Qty required_reservation(const Order& o);
    void refresh_reservation(Order& o);
    void become_uncertain(Order& o);
    void anomaly(const char* what, const ExecReport& r);
    void apply_uncertain(Order& o, const ExecReport& r);
    void apply_status(Order& o, const ExecReport& r);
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
