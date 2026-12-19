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
//  - Cancel / replace (Phase 2) work on resting limits only. Replace changes qty and price;
//    if the new price crosses, the order fills in full at the touch. Anything not resting
//    gets CANCEL_REJECT: TooLateToCancel if the id was seen before, else UnknownOrder.
//  - Duplicate client ids are accepted (bug B2, kept on purpose: this is the regression mode).
//
// This is the "touch" fill model, kept unchanged as the regression mode (--fill-model touch).
// The default is MatchingEngine (matching_engine.h): a shared limit order book.
//
// Used two ways: in-process as the pipeline's OrderGateway, and inside the
// exchange process as the matching engine of each TCP session (OrderServer).

#include "gateway.h"
#include "types.h"

#include <algorithm>
#include <vector>

namespace oms {

class ExchangeSim final : public OrderGateway {
public:
    // keep_history: remember every order's latest state so order_status() can answer (the
    // exchange process turns it on for reconciliation; the in-process pipeline does not need it).
    explicit ExchangeSim(bool keep_history = false) : keep_history_(keep_history) {}

    // New market data. Resting orders that now cross are filled.
    void on_tick(const Tick& t);

    void send_order(const Order& order) override;
    void cancel_order(OrderId id) override;
    void replace_order(OrderId id, Qty new_qty, Price new_px) override;
    void reserve(std::size_t orders) override { outbox_.reserve(std::min<std::size_t>(orders, 4'096)); }

    // Hands over every report produced since the last call, oldest first.
    std::vector<ExecReport> take_reports();

    // OrderGateway: in-process, reports are ready immediately, and the
    // simulator is driven by the same ticks the pipeline sees.
    void poll_reports(std::vector<ExecReport>& out) override;
    bool wait_for_reports(int /*timeout_ms*/) override { return false; }
    void on_market_tick(const Tick& t) override { on_tick(t); }

    std::size_t resting_orders() const { return resting_.size(); }

    // Phase 3 (needs keep_history): the latest state of a client order as a STATUS report
    // (reason NotReceived if never seen), and cancel-all for cancel-on-disconnect.
    ExecReport order_status(OrderId id) const;
    std::size_t cancel_all(ExecReason why);

private:
    bool crosses(Side side, Price limit_px) const;
    Price touch_price(Side side) const { return side == Side::Buy ? ask_ : bid_; }
    // A report about order `o`; cum/leaves follow from `filled` (touch fills are all-or-nothing).
    void report(ExecType type, const Order& o, bool filled, Qty last_qty = 0, Price last_px = 0,
                ExecReason why = ExecReason::None, ResponseTo to = ResponseTo::None);
    std::vector<Order>::iterator find_resting(OrderId id);

    bool        has_market_ = false;
    bool        has_seq_    = false;
    SeqNum      last_seq_   = 0;
    Price       bid_ = 0;
    Price       ask_ = 0;
    TimestampNs now_ = 0;
    ExecId      next_exec_id_ = 0;
    ExchOrderId next_exch_id_ = 0;
    OrderId     max_seen_id_  = 0;
    bool        keep_history_ = false;

    struct Known {
        ExchOrderId exch_id = 0;
        ExecId      last_exec = 0;
        Qty         qty = 0;
        Price       px = 0;
        Qty         cum = 0;
        Qty         leaves = 0;
    };
    std::vector<Known>         known_;        // keep_history only
    std::vector<std::uint32_t> known_by_id_;  // client id -> index + 1 into known_ (0 = never seen)

    std::vector<Order>      resting_;
    std::vector<ExecReport> outbox_;
};

}  // namespace oms
