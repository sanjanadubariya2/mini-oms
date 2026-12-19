// Phase 4: the pre-trade risk engine. Limits at their boundaries, overflow, reservations through
// the order lifecycle (partial fills, cancel races, rejects, uncertain orders, duplicates,
// replaces), stale data, the persistent kill switch, the decision log, why atomics are not
// enough, real threads on one account, two pipelines on one account, and over-execution.
#include "check.h"
#include "exchange_sim.h"
#include "oms.h"
#include "pipeline.h"
#include "risk.h"
#include "strategy.h"

#include <atomic>
#include <cstdio>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace oms;

constexpr TimestampNs kNow = 1'000'000'000;  // 1 s on the market clock

MarketState market(Price bid = 9'995, Price ask = 10'005, Price last = 10'000, TimestampNs ts = kNow) {
    MarketState m;
    m.valid = true;
    m.bid = bid;
    m.ask = ask;
    m.last = last;
    m.ts_ns = ts;
    return m;
}

OrderIntent buy(Qty qty) { return OrderIntent{Side::Buy, OrderType::Market, qty, 0, TimeInForce::Day}; }
OrderIntent sell(Qty qty) { return OrderIntent{Side::Sell, OrderType::Market, qty, 0, TimeInForce::Day}; }
OrderIntent limit(Side side, Qty qty, Price px) { return OrderIntent{side, OrderType::Limit, qty, px, TimeInForce::Day}; }

// Generous limits; each test tightens the one it is about.
RiskLimits loose() {
    RiskLimits l;
    l.max_order_qty = 1'000;
    l.max_order_notional = kNoLimit;
    l.max_long_qty = 1'000'000;
    l.max_short_qty = 1'000'000;
    l.max_gross_notional = kNoLimit;
    l.max_open_orders = 1'000;
    l.max_orders_per_window = kNoLimit;
    l.max_loss = kNoLimit;
    return l;
}

bool invariants(const RiskEngine& r) {
    std::string why;
    if (r.check_invariants(&why)) return true;
    std::fprintf(stderr, "    risk invariant broken: %s\n", why.c_str());
    return false;
}

// An exchange report written by hand (protocol v3 fields).
ExecReport rep(ExecType type, OrderId id, ExecId exec, Qty last_qty = 0, Price last_px = 0, Qty cum = 0,
               Qty leaves = 0, Qty order_qty = 0, Price limit_px = 0) {
    ExecReport r;
    r.type = type;
    r.order_id = id;
    r.exec_id = exec;
    r.exch_order_id = 1'000 + id;
    r.last_qty = last_qty;
    r.last_px = last_px;
    r.cum_qty = cum;
    r.leaves_qty = leaves;
    r.order_qty = order_qty;
    r.limit_px = limit_px;
    r.ts_ns = kNow;
    return r;
}

// One account: a risk engine fed by a real OMS, wired as the pipeline wires them.
struct Account {
    RiskEngine                 risk;
    OMS                        oms;
    std::vector<ReservationId> res;  // res[id - 1]
    ExecId                     exec = 0;

    explicit Account(RiskLimits l) : risk(l) {}

    RiskResult send(const OrderIntent& i, const MarketState& m = market(), ParentId parent = 0, bool stale = false) {
        const RiskDecision d = risk.check_and_reserve(i, parent, m, stale, m.ts_ns);
        if (d.result == RiskResult::Pass) {
            oms.on_new_order(i, m.ts_ns);
            res.push_back(d.id);
        }
        return d.result;
    }
    void apply(const ExecReport& r) {
        oms.on_exec_report(r);
        if (r.order_id >= 1 && r.order_id <= res.size()) risk.sync(res[r.order_id - 1], *oms.find(r.order_id));
    }
    const Order& order(OrderId id) const { return *oms.find(id); }
    void ack(OrderId id) { apply(rep(ExecType::Ack, id, ++exec, 0, 0, 0, order(id).qty, order(id).qty, order(id).limit_px)); }
    void fill(OrderId id, Qty q, Price px) {
        const Order& o = order(id);
        apply(rep(ExecType::Fill, id, ++exec, q, px, o.cum_qty + q, o.qty - o.cum_qty - q, o.qty, o.limit_px));
    }
    void cancelled(OrderId id) {
        const Order& o = order(id);
        apply(rep(ExecType::Cancelled, id, ++exec, o.qty - o.cum_qty, 0, o.cum_qty, 0, o.qty, o.limit_px));
    }
    // Risk agrees with the OMS: same reservation per side, same position, both consistent.
    bool consistent() const {
        const PositionView v = oms.view(10'000);
        std::string why;
        if (!oms.check_invariants(&why)) {
            std::fprintf(stderr, "    OMS invariant broken: %s\n", why.c_str());
            return false;
        }
        return invariants(risk) && risk.exposure().reserved_buy_qty == v.open_buy_qty &&
               risk.exposure().reserved_sell_qty == v.open_sell_qty && risk.exposure().position == v.position;
    }
};

// ---------------------------------------------------------------- limits

void test_pass_reserves_at_once() {
    Account a(loose());
    CHECK(a.send(buy(100)) == RiskResult::Pass);
    const RiskExposure& x = a.risk.exposure();
    CHECK(x.reserved_buy_qty == 100 && x.reserved_buy_notional == 100 * 10'005 && x.open_orders == 1);
    CHECK(a.risk.count(RiskResult::Pass) == 1 && a.consistent());
}

void test_boundaries() {
    RiskLimits l = loose();
    l.max_order_qty = 100;
    l.max_order_notional = 100 * 10'005;  // exactly 100 shares at the ask
    l.max_long_qty = 250;
    l.max_short_qty = 150;
    l.max_open_orders = 3;
    Account a(l);
    CHECK(a.send(buy(100)) == RiskResult::Pass);             // qty and notional exactly at their limits
    CHECK(a.send(buy(101)) == RiskResult::OrderQtyTooLarge);
    CHECK(a.send(limit(Side::Buy, 100, 10'006)) == RiskResult::NotionalTooLarge);  // one paisa a share over
    CHECK(a.send(buy(100)) == RiskResult::Pass);             // worst long 200
    CHECK(a.send(buy(51)) == RiskResult::LongLimit);         // 251 > 250
    CHECK(a.send(buy(50)) == RiskResult::Pass);              // exactly 250; 3 open orders
    CHECK(a.send(sell(1)) == RiskResult::OpenOrderLimit);    // a fourth live order
    a.ack(3);
    a.fill(3, 50, 10'005);                                   // order 3 done: one slot free, position 50
    // Selling against the long position: worst short = 0 working + 100 - position 50 = 50.
    CHECK(a.send(sell(100)) == RiskResult::Pass);
    CHECK(a.send(sell(1)) == RiskResult::OpenOrderLimit);    // 3 live again
    CHECK(a.consistent());
}

void test_short_and_gross_boundaries() {
    RiskLimits l = loose();
    l.max_short_qty = 150;
    l.max_gross_notional = 200 * 10'000;  // |position| x last + working orders
    Account a(l);
    CHECK(a.send(sell(100)) == RiskResult::Pass);   // worst short 100; gross 100 x bid
    CHECK(a.send(sell(51)) == RiskResult::ShortLimit);
    CHECK(a.send(sell(50)) == RiskResult::Pass);    // exactly 150
    // Gross so far: 150 x 9,995 = 1,499,250 reserved. A buy of 51 at the ask (510,255) would make
    // 2,009,505 > 2,000,000; 50 (500,250) makes 1,999,500.
    CHECK(a.send(buy(51)) == RiskResult::GrossExposure);
    CHECK(a.risk.log().at(a.risk.log().size() - 1).value == 2'009'505);
    CHECK(a.send(buy(50)) == RiskResult::Pass);
    CHECK(a.consistent());
}

void test_invalid_and_market_data() {
    Account a(loose());
    CHECK(a.send(buy(0)) == RiskResult::InvalidOrder);
    CHECK(a.send(limit(Side::Buy, 10, 0)) == RiskResult::InvalidOrder);
    MarketState none;
    CHECK(a.send(buy(10), none) == RiskResult::NoMarket);
    CHECK(a.send(buy(10), market(10'005, 10'005)) == RiskResult::CrossedMarket);  // bid == ask
    CHECK(a.send(buy(10), market(10'010, 10'000)) == RiskResult::CrossedMarket);
    CHECK(a.send(buy(10), market(), 0, true) == RiskResult::StaleMarketData);     // the feed says so
    // Age on the market clock: exactly max_md_age passes, one nanosecond more does not.
    const RiskLimits& l = a.risk.limits();
    CHECK(a.risk.check_and_reserve(buy(10), 0, market(), false, kNow + l.max_md_age_ns).result == RiskResult::Pass);
    CHECK(a.risk.check_and_reserve(buy(10), 0, market(), false, kNow + l.max_md_age_ns + 1).result ==
          RiskResult::StaleMarketData);
    CHECK(a.risk.count(RiskResult::StaleMarketData) == 2 && invariants(a.risk));
}

void test_price_collar_and_b3() {
    RiskLimits l = loose();
    l.collar_bps = 500;  // +-5% of the last trade (10,000)
    Account a(l);
    CHECK(a.send(limit(Side::Buy, 10, 10'500)) == RiskResult::Pass);       // exactly +5%
    CHECK(a.send(limit(Side::Buy, 10, 10'501)) == RiskResult::PriceCollar);
    CHECK(a.send(limit(Side::Sell, 10, 9'500)) == RiskResult::Pass);       // exactly -5%
    CHECK(a.send(limit(Side::Sell, 1'000, 1)) == RiskResult::PriceCollar); // B3's "sell at Rs 0.01"
    // B3 without the collar: the notional is valued where the order would trade (the bid), not
    // at its limit, so a fat-finger sell cannot slip under the notional limit.
    RiskLimits n = loose();
    n.collar_bps = kNoLimit;
    n.max_order_notional = 1'000 * 100;  // Rs 1,000
    Account b(n);
    CHECK(b.send(limit(Side::Sell, 1'000, 1)) == RiskResult::NotionalTooLarge);  // 1,000 x bid, not x 1 paisa
    CHECK(b.send(limit(Side::Buy, 1'000, 1)) == RiskResult::Pass);               // a buy pays at most its limit
}

void test_overflow_is_refused_not_wrapped() {
    RiskLimits l = loose();
    l.max_order_qty = kNoLimit;
    l.max_long_qty = kNoLimit;
    l.collar_bps = kNoLimit;
    Account a(l);
    const MarketState m = market(1, 2, 1);
    const Qty huge = 4'000'000'000'000'000'000;  // 4e18 shares at 2 paise = 8e18: still fits
    CHECK(a.send(buy(huge), m) == RiskResult::Pass);
    CHECK(a.send(buy(huge), m) == RiskResult::Overflow);  // gross 8e18 + 8e18 does not fit in int64
    CHECK(a.send(buy(std::numeric_limits<Qty>::max()), market()) == RiskResult::Overflow);  // qty x price
    CHECK(a.risk.exposure().reserved_buy_qty == huge && invariants(a.risk));
}

void test_rate_limit() {
    RiskLimits l = loose();
    l.max_orders_per_window = 3;
    l.rate_window_ns = 1'000'000'000;
    RiskEngine r(l);
    const auto at = [&](TimestampNs t) { return r.check_and_reserve(buy(1), 0, market(9'995, 10'005, 10'000, t), false, t).result; };
    CHECK(at(0) == RiskResult::Pass);
    CHECK(at(100'000'000) == RiskResult::Pass);
    CHECK(at(200'000'000) == RiskResult::Pass);
    CHECK(at(300'000'000) == RiskResult::RateLimit);    // a fourth within one second
    CHECK(at(999'999'999) == RiskResult::RateLimit);    // the first is still inside the window
    CHECK(at(1'000'000'000) == RiskResult::Pass);       // the first has just left it
    CHECK(at(1'000'000'001) == RiskResult::RateLimit);  // refusals did not use up the window
    CHECK(at(1'100'000'000) == RiskResult::Pass);
    l.max_orders_per_window = 0;
    RiskEngine z(l);
    CHECK(z.check_and_reserve(buy(1), 0, market(), false, kNow).result == RiskResult::RateLimit);
}

void test_limits_are_validated() {
    RiskLimits l;
    l.max_long_qty = -1;
    CHECK_THROWS(RiskEngine{l});
    RiskLimits w;
    w.rate_window_ns = 0;
    CHECK_THROWS(RiskEngine{w});
    RiskLimits big;
    big.max_orders_per_window = 2'000'000;
    CHECK_THROWS(RiskEngine{big});
}

// ---------------------------------------------------------------- parent orders and over-execution

void test_parent_limits() {
    RiskLimits l = loose();
    l.max_parent_qty = 1'000;
    Account a(l);
    RiskResult why = RiskResult::Pass;
    CHECK(a.risk.register_parent(Side::Buy, 1'001, 0, &why) == 0 && why == RiskResult::ParentQtyTooLarge);
    CHECK(a.risk.register_parent(Side::Buy, 0, 0, &why) == 0 && why == RiskResult::InvalidOrder);
    const ParentId p = a.risk.register_parent(Side::Buy, 1'000, 0);
    CHECK(p == 1);
    CHECK(a.send(buy(400), market(), p) == RiskResult::Pass);
    CHECK(a.send(buy(400), market(), p) == RiskResult::Pass);
    CHECK(a.send(buy(201), market(), p) == RiskResult::ParentQtyExceeded);  // working 800 + 201
    CHECK(a.send(sell(10), market(), p) == RiskResult::ParentSideMismatch);
    CHECK(a.send(buy(10), market(), 7) == RiskResult::ParentUnknown);
    CHECK(a.send(buy(10), market(), kInvalidParent) == RiskResult::ParentUnknown);
    a.ack(1);
    a.fill(1, 400, 10'005);
    CHECK(a.risk.parent_filled(p) == 400 && a.risk.parent_reserved(p) == 400);
    CHECK(a.send(buy(201), market(), p) == RiskResult::ParentQtyExceeded);  // filled counts too
    a.ack(2);
    a.fill(2, 150, 10'005);
    a.cancelled(2);  // 250 cancelled: only now is the room back
    CHECK(a.risk.parent_filled(p) == 550 && a.risk.parent_reserved(p) == 0);
    CHECK(a.send(buy(450), market(), p) == RiskResult::Pass);  // exactly the parent
    CHECK(a.send(buy(1), market(), p) == RiskResult::ParentQtyExceeded);
    CHECK(a.consistent());
}

// Reports arrive `delay` ticks after the order was sent (like a slow exchange link).
class DelayedGateway final : public OrderGateway {
public:
    explicit DelayedGateway(int delay) : delay_(delay) {}
    void send_order(const Order& o) override { pending_.push_back({o.id, o.qty, ticks_ + delay_}); }
    void cancel_order(OrderId) override {}
    void replace_order(OrderId, Qty, Price) override {}
    void poll_reports(std::vector<ExecReport>& out) override {
        out.insert(out.end(), ready_.begin(), ready_.end());
        ready_.clear();
    }
    bool wait_for_reports(int) override { return false; }
    void on_market_tick(const Tick& t) override {
        ++ticks_;
        std::vector<Pending> later;
        for (const Pending& p : pending_) {
            if (p.due > ticks_) {
                later.push_back(p);
                continue;
            }
            ready_.push_back(rep(ExecType::Ack, p.id, ++exec_, 0, 0, 0, p.qty, p.qty));
            ready_.push_back(rep(ExecType::Fill, p.id, ++exec_, p.qty, t.ask, p.qty, 0, p.qty));
        }
        pending_ = later;
    }

private:
    struct Pending {
        OrderId id;
        Qty     qty;
        int     due;
    };
    int                     delay_;
    int                     ticks_ = 0;
    ExecId                  exec_ = 0;
    std::vector<Pending>    pending_;
    std::vector<ExecReport> ready_;
};

// A strategy with a classic bug: it counts what has filled, not what is still working, so with
// a slow link it keeps sending the same shares again.
class ForgetsWorkingOrders final : public Strategy {
public:
    explicit ForgetsWorkingOrders(Qty target) : target_(target) {}
    std::optional<OrderIntent> on_market(const MarketState&, const PositionView& p) override {
        const Qty need = target_ - p.filled_buy_qty;
        if (need <= 0) return std::nullopt;
        return buy(std::min<Qty>(need, 250));
    }

private:
    Qty target_;
};

Tick tick(SeqNum seq) { return Tick{seq, kNow + static_cast<TimestampNs>(seq), 9'995, 10'005, 10'000, 100}; }

Qty run_forgetful(bool with_parent) {
    ForgetsWorkingOrders s(1'000);
    RiskLimits l = loose();
    Pipeline p(s, l, std::make_unique<DelayedGateway>(3));
    if (with_parent) CHECK(p.set_parent(Side::Buy, 1'000) == RiskResult::Pass);
    for (SeqNum i = 1; i <= 20; ++i) p.on_tick(tick(i));
    if (with_parent) {
        CHECK(p.risk().count(RiskResult::ParentQtyExceeded) > 0);
        CHECK(p.risk().peak_worst_long() <= 1'000 && invariants(p.risk()));
    }
    return p.oms().view(10'000).position;
}

void test_parent_check_prevents_over_execution() {
    CHECK(run_forgetful(false) > 1'000);   // the bug is real: without the parent check it over-buys
    CHECK(run_forgetful(true) == 1'000);   // with it, exactly the parent and not one share more
}

// ---------------------------------------------------------------- reservations through the lifecycle

void test_partial_fills_reduce_the_reservation() {
    Account a(loose());
    CHECK(a.send(limit(Side::Buy, 100, 10'000)) == RiskResult::Pass);
    a.ack(1);
    a.fill(1, 30, 9'990);
    const RiskExposure& x = a.risk.exposure();
    CHECK(x.reserved_buy_qty == 70 && x.reserved_buy_notional == 70 * 10'000);
    CHECK(x.position == 30 && x.buy_notional == 30 * 9'990 && x.open_orders == 1);
    a.fill(1, 70, 10'000);
    CHECK(x.reserved_buy_qty == 0 && x.reserved_buy_notional == 0 && x.open_orders == 0 && x.position == 100);
    CHECK(a.consistent());
}

void test_pending_cancel_keeps_the_reservation() {
    RiskLimits l = loose();
    l.max_long_qty = 150;
    Account a(l);
    CHECK(a.send(limit(Side::Buy, 100, 10'000)) == RiskResult::Pass);
    a.ack(1);
    CHECK(a.oms.request_cancel(1));
    a.risk.sync(a.res[0], a.order(1));
    CHECK(a.risk.exposure().reserved_buy_qty == 100);       // not released on request
    CHECK(a.send(buy(100)) == RiskResult::LongLimit);       // would fit only if it were
    a.fill(1, 40, 10'000);                                  // the race: it fills while the cancel is pending
    CHECK(a.risk.exposure().reserved_buy_qty == 60 && a.risk.exposure().position == 40);
    CHECK(a.send(buy(51)) == RiskResult::LongLimit);        // 40 + 60 + 51 > 150
    a.cancelled(1);                                         // confirmed: 60 released
    CHECK(a.risk.exposure().reserved_buy_qty == 0 && a.risk.exposure().open_orders == 0);
    CHECK(a.send(buy(110)) == RiskResult::Pass);            // exactly 150
    CHECK(a.consistent());
}

void test_filled_before_cancel_completes() {
    Account a(loose());
    CHECK(a.send(limit(Side::Buy, 100, 10'000)) == RiskResult::Pass);
    a.ack(1);
    CHECK(a.oms.request_cancel(1));
    a.fill(1, 100, 10'000);  // filled in full before the exchange saw the cancel
    ExecReport late = rep(ExecType::CancelReject, 1, ++a.exec, 0, 0, 100, 0, 100, 10'000);  // "too late"
    late.response_to = ResponseTo::Cancel;
    late.reason = ExecReason::TooLateToCancel;
    a.apply(late);
    CHECK(a.oms.stats().late_rejects == 1);
    CHECK(a.risk.exposure().reserved_buy_qty == 0 && a.risk.exposure().position == 100);
    CHECK(a.risk.exposure().open_orders == 0 && a.consistent());
}

void test_reject_releases() {
    Account a(loose());
    CHECK(a.send(buy(100)) == RiskResult::Pass);
    a.apply(rep(ExecType::Reject, 1, ++a.exec));
    CHECK(a.risk.exposure().reserved_buy_qty == 0 && a.risk.exposure().open_orders == 0 && a.consistent());
}

void test_uncertain_keeps_the_reservation() {
    Account a(loose());
    CHECK(a.send(buy(100)) == RiskResult::Pass);
    CHECK(a.send(sell(50)) == RiskResult::Pass);
    a.ack(1);
    a.fill(1, 20, 10'005);
    CHECK(a.oms.mark_all_uncertain() == 2);
    for (OrderId id = 1; id <= 2; ++id) a.risk.sync(a.res[id - 1], a.order(id));
    CHECK(a.risk.exposure().reserved_buy_qty == 80 && a.risk.exposure().reserved_sell_qty == 50);
    CHECK(a.risk.exposure().open_orders == 2 && a.consistent());
    // Reconciliation: the exchange says order 2 never arrived.
    ExecReport st = rep(ExecType::Status, 2, 0, 0, 0, 0, 0, 50);
    st.reason = ExecReason::NotReceived;
    a.apply(st);
    CHECK(a.order(2).status == OrderStatus::Rejected && a.risk.exposure().reserved_sell_qty == 0);
    CHECK(a.risk.exposure().reserved_buy_qty == 80 && a.consistent());
}

void test_duplicate_reports_count_once() {
    Account a(loose());
    CHECK(a.send(buy(100)) == RiskResult::Pass);
    a.ack(1);
    const ExecReport f = rep(ExecType::Fill, 1, ++a.exec, 60, 10'005, 60, 40, 100);
    a.apply(f);
    a.apply(f);  // the same exec id again (e.g. replayed after a reconnect)
    a.apply(f);
    CHECK(a.oms.stats().duplicate_reports == 2);
    CHECK(a.risk.exposure().position == 60 && a.risk.exposure().reserved_buy_qty == 40);
    a.risk.sync(a.res[0], a.order(1));  // and sync itself is idempotent
    CHECK(a.risk.exposure().position == 60 && a.consistent());
    a.fill(1, 40, 10'005);
    a.apply(rep(ExecType::Fill, 1, a.exec, 40, 10'005, 100, 0, 100));  // duplicate after completion
    CHECK(a.risk.exposure().position == 100 && a.risk.exposure().open_orders == 0 && a.consistent());
}

void test_replace_reserves_the_worst_case() {
    RiskLimits l = loose();
    l.max_long_qty = 200;
    Account a(l);
    CHECK(a.send(limit(Side::Buy, 100, 9'990)) == RiskResult::Pass);
    a.ack(1);
    const MarketState m = market();
    CHECK(a.risk.check_and_reserve_replace(a.res[0], a.order(1), 201, 9'990, m, false, kNow) == RiskResult::LongLimit);
    CHECK(a.risk.exposure().reserved_buy_qty == 100);  // a refused replace changes nothing
    CHECK(a.risk.check_and_reserve_replace(a.res[0], a.order(1), 150, 9'995, m, false, kNow) == RiskResult::Pass);
    CHECK(a.risk.exposure().reserved_buy_qty == 150 && a.risk.exposure().reserved_buy_notional == 150 * 9'995);
    CHECK(a.oms.request_replace(1, 150, 9'995));
    a.risk.sync(a.res[0], a.order(1));
    CHECK(a.risk.exposure().reserved_buy_qty == 150 && a.consistent());  // max(old, new) while pending
    // Rejected: back to the old terms.
    ExecReport cr = rep(ExecType::CancelReject, 1, ++a.exec, 0, 0, 0, 100, 100, 9'990);
    cr.response_to = ResponseTo::Replace;
    cr.reason = ExecReason::InvalidReplace;
    a.apply(cr);
    CHECK(a.risk.exposure().reserved_buy_qty == 100 && a.risk.exposure().reserved_buy_notional == 100 * 9'990);
    // A smaller replace adds no risk: it passes even with the kill switch tripped.
    a.risk.trip_kill_switch();
    CHECK(a.risk.check_and_reserve_replace(a.res[0], a.order(1), 80, 9'990, m, false, kNow) == RiskResult::Pass);
    CHECK(a.risk.check_and_reserve_replace(a.res[0], a.order(1), 120, 9'990, m, false, kNow) == RiskResult::KillSwitch);
    CHECK(a.risk.check_and_reserve_replace(0, a.order(1), 80, 9'990, m, false, kNow) == RiskResult::InvalidOrder);
    CHECK(a.consistent());
}

void test_adopt_restored_orders() {
    // A restart: the OMS was rebuilt from a journal; risk takes the orders as they are.
    Account a(loose());
    CHECK(a.send(limit(Side::Buy, 100, 10'000)) == RiskResult::Pass);
    CHECK(a.send(sell(40)) == RiskResult::Pass);
    a.ack(1);
    a.fill(1, 30, 10'000);
    a.ack(2);
    a.fill(2, 40, 9'995);
    RiskEngine fresh(loose());
    for (OrderId id = 1; id <= 2; ++id) fresh.adopt(a.order(id), 0, 0);
    CHECK(fresh.exposure().position == a.risk.exposure().position);
    CHECK(fresh.exposure().reserved_buy_qty == 70 && fresh.exposure().open_orders == 1);
    CHECK(fresh.exposure().buy_notional == a.risk.exposure().buy_notional && invariants(fresh));
}

// ---------------------------------------------------------------- kill switch

void test_kill_switch_latches_until_reset() {
    RiskLimits l = loose();
    l.max_loss = 1'000;  // Rs 10
    Account a(l);
    CHECK(a.send(buy(100)) == RiskResult::Pass);
    a.ack(1);
    a.fill(1, 100, 10'005);
    CHECK(a.send(buy(1), market(9'985, 9'995, 9'990)) == RiskResult::KillSwitch);  // 100 x -15 = -1,500
    CHECK(a.risk.killed() && a.risk.kill_reason() == KillReason::LossLimit);
    CHECK(a.send(buy(1), market(10'095, 10'105, 10'100)) == RiskResult::KillSwitch);  // P&L back up: still off
    CHECK(!a.risk.reset_kill_switch("", kNow) && a.risk.killed());                    // a reason is required
    CHECK(a.risk.reset_kill_switch("loss reviewed by desk head", kNow) && !a.risk.killed());
    CHECK(a.send(buy(1), market(10'095, 10'105, 10'100)) == RiskResult::Pass);
    CHECK(a.send(buy(1), market(9'985, 9'995, 9'990)) == RiskResult::KillSwitch);  // reset is not an override
    a.risk.reset_kill_switch("again", kNow);
    a.risk.trip_kill_switch();  // manual halt
    CHECK(a.risk.kill_reason() == KillReason::Manual && a.send(buy(1)) == RiskResult::KillSwitch);
}

void test_drawdown_trips() {
    RiskLimits l = loose();
    l.max_drawdown = 2'000;
    Account a(l);
    CHECK(a.send(buy(100)) == RiskResult::Pass);
    a.ack(1);
    a.fill(1, 100, 10'000);
    CHECK(a.send(buy(1), market(10'045, 10'055, 10'050)) == RiskResult::Pass);       // P&L +5,000: the peak
    CHECK(a.send(buy(1), market(10'025, 10'035, 10'031)) == RiskResult::Pass);       // +3,100: 1,900 down
    CHECK(a.send(buy(1), market(10'025, 10'035, 10'030)) == RiskResult::KillSwitch); // 2,000 down
    CHECK(a.risk.kill_reason() == KillReason::Drawdown);
}

std::string read_file(const std::string& path) {
    std::ifstream f(path);
    std::stringstream ss;
    ss << f.rdbuf();
    return ss.str();
}

void test_kill_switch_survives_restart() {
    const std::string path = "test_risk_state.txt";
    std::remove(path.c_str());
    {
        RiskEngine r(loose());
        CHECK(r.attach_state_file(path) && !r.killed());  // no file yet: a clean start
        r.trip_kill_switch(KillReason::LossLimit, kNow);
        CHECK(read_file(path).find("killed 1") != std::string::npos);
    }
    {
        RiskEngine r(loose());  // the restart
        CHECK(r.attach_state_file(path) && r.killed() && r.kill_reason() == KillReason::StateFile);
        CHECK(r.check_and_reserve(buy(1), 0, market(), false, kNow).result == RiskResult::KillSwitch);
        CHECK(r.reset_kill_switch("restart after review", kNow) && !r.killed());
    }
    {
        RiskEngine r(loose());
        CHECK(r.attach_state_file(path) && !r.killed());  // the reset was persisted too
    }
    {
        std::ofstream(path) << "garbage\n";
        RiskEngine r(loose());
        std::string err;
        CHECK(!r.attach_state_file(path, &err) && r.killed() && r.kill_reason() == KillReason::StateFileUnreadable);
        CHECK(!err.empty() && read_file(path) == "garbage\n");  // fail closed, and keep the evidence
    }
    std::remove(path.c_str());
}

// ---------------------------------------------------------------- audit log

void test_decision_log() {
    RiskLimits l = loose();
    l.max_order_qty = 100;
    RiskEngine r(l, 4);
    r.check_and_reserve(buy(50), 0, market(), false, kNow);
    r.check_and_reserve(buy(150), 0, market(), false, kNow + 1);
    const RiskDecisionRecord& refused = r.log().at(1);
    CHECK(refused.result == RiskResult::OrderQtyTooLarge && refused.value == 150 && refused.limit == 100);
    CHECK(refused.reservation == 0 && refused.seq == 2 && refused.now == kNow + 1);
    CHECK(r.log().at(0).result == RiskResult::Pass && r.log().at(0).reservation == 1 && r.log().at(0).px == 10'005);
    for (int i = 0; i < 4; ++i) r.check_and_reserve(buy(1), 0, market(), false, kNow);
    CHECK(r.log().total() == 6 && r.log().size() == 4 && r.log().dropped() == 2 && r.log().at(0).seq == 3);
    const std::string path = "test_risk_log.csv";
    CHECK(r.log().write_csv(path, "unit", false) && r.log().write_csv(path, "unit2", true));
    const std::string csv = read_file(path);
    CHECK(csv.rfind("label,seq,", 0) == 0 && csv.find("unit2,6,") != std::string::npos);
    CHECK(csv.find("label,seq,", 1) == std::string::npos);  // one header when appending
    std::remove(path.c_str());
}

// ---------------------------------------------------------------- atomicity

// Every step below is an atomic operation, and the limit still breaks: the check and the update
// are separate steps, and another actor can act in between. Interleaved by hand so the test is
// deterministic; real threads only make it rarer, not impossible.
void test_atomics_alone_are_not_enough() {
    const Qty kLimit = 5'000;
    std::atomic<Qty> reserved{0};
    const auto fits = [&](Qty q) { return reserved.load() + q <= kLimit; };
    const bool a_ok = fits(3'000);  // A checks
    const bool b_ok = fits(3'000);  // B checks before A has reserved
    if (a_ok) reserved.fetch_add(3'000);
    if (b_ok) reserved.fetch_add(3'000);
    CHECK(a_ok && b_ok && reserved.load() == 6'000);  // 6,000 > 5,000

    // A CAS loop makes one counter safe on its own, but an order must fit under two limits at
    // once. Quantity by CAS, notional checked then added: the notional limit breaks.
    const Price kNotionalLimit = 5'000 * 10'000;
    std::atomic<Qty> qty{0};
    std::atomic<Price> notional{0};
    const auto cas_qty = [&](Qty q) {
        Qty cur = qty.load();
        while (cur + q <= kLimit) {
            if (qty.compare_exchange_weak(cur, cur + q)) return true;
        }
        return false;
    };
    const bool a_n = notional.load() + 2'000 * 15'000 <= kNotionalLimit;  // A: 2,000 at Rs 150
    const bool b_n = notional.load() + 2'000 * 15'000 <= kNotionalLimit;  // B, same
    const bool a_q = a_n && cas_qty(2'000);
    const bool b_q = b_n && cas_qty(2'000);
    if (a_q) notional.fetch_add(2'000 * 15'000);
    if (b_q) notional.fetch_add(2'000 * 15'000);
    CHECK(qty.load() == 4'000 && notional.load() == 60'000'000 && notional.load() > kNotionalLimit);

    // The engine decides over all its limits in one step: the second intent sees the first.
    RiskLimits l = loose();
    l.max_order_qty = kLimit;
    l.max_long_qty = kLimit;
    RiskEngine r(l);
    CHECK(r.check_and_reserve(buy(3'000), 0, market(), false, kNow).result == RiskResult::Pass);
    CHECK(r.check_and_reserve(buy(3'000), 0, market(), false, kNow).result == RiskResult::LongLimit);
}

// Four threads on one account through ConcurrentRiskEngine: new orders, partial fills and
// cancels at random. The account never holds more than its limits, and the books balance.
void test_concurrent_threads_never_exceed_limits() {
    RiskLimits l = loose();
    l.max_order_qty = 50;
    l.max_long_qty = 1'000;
    l.max_short_qty = 1'000;
    l.max_open_orders = 20;
    l.max_gross_notional = 1'200 * 10'005;
    ConcurrentRiskEngine shared(l, 64);
    shared.with_lock([](RiskEngine& e) {
        e.reserve(200'000);
        return 0;
    });
    constexpr int kThreads = 4, kSteps = 20'000;
    std::atomic<std::uint64_t> passes{0};
    const auto worker = [&](std::uint64_t seed) {
        struct Mine {
            ReservationId id;
            Order         o;
        };
        std::vector<Mine> live;
        std::uint64_t s = seed;
        const auto rnd = [&](std::uint64_t n) {
            s = s * 6364136223846793005ull + 1442695040888963407ull;
            return (s >> 33) % n;
        };
        // last == bid: a sell is reserved at the bid and its fill is marked at the last trade, so
        // with last == bid a fill never raises gross exposure and the peak is comparable with the
        // limit. (With last > bid a fill may raise it by (last - bid) a share: a pre-trade limit
        // bounds what is approved, not later marks.)
        const MarketState m = market(9'995, 10'005, 9'995);
        for (int step = 0; step < kSteps; ++step) {
            const std::uint64_t what = rnd(3);
            if (what == 0 || live.empty()) {
                const Side side = rnd(2) ? Side::Buy : Side::Sell;
                const OrderIntent in{side, OrderType::Market, static_cast<Qty>(1 + rnd(50)), 0, TimeInForce::Day};
                const RiskDecision d = shared.check_and_reserve(in, 0, m, false, kNow);
                if (d.result != RiskResult::Pass) continue;
                passes.fetch_add(1, std::memory_order_relaxed);
                Order o;
                o.side = side;
                o.qty = in.qty;
                o.status = OrderStatus::Working;
                o.reserved = in.qty;
                live.push_back({d.id, o});
            } else {
                const std::size_t i = static_cast<std::size_t>(rnd(live.size()));
                Order& o = live[i].o;
                if (what == 1) {  // a partial or full fill at the touch
                    const Qty q = 1 + static_cast<Qty>(rnd(static_cast<std::uint64_t>(o.leaves())));
                    o.cum_qty += q;
                    o.cum_notional += q * (o.side == Side::Buy ? m.ask : m.bid);
                    o.status = o.leaves() == 0 ? OrderStatus::Filled : OrderStatus::PartiallyFilled;
                } else {  // cancel confirmed
                    o.status = OrderStatus::Cancelled;
                }
                o.reserved = o.is_terminal() ? 0 : o.leaves();
                shared.sync(live[i].id, o);
                if (o.is_terminal()) {
                    live[i] = live.back();
                    live.pop_back();
                }
            }
        }
    };
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) threads.emplace_back(worker, 12'345u + static_cast<std::uint64_t>(t));
    for (std::thread& t : threads) t.join();
    shared.with_lock([&](RiskEngine& e) {
        CHECK(invariants(e));
        CHECK(e.peak_worst_long() <= 1'000 && e.peak_worst_short() <= 1'000);
        CHECK(e.peak_gross() <= 1'200 * 10'005);
        CHECK(e.count(RiskResult::Pass) == passes.load());
        CHECK(e.count(RiskResult::LongLimit) + e.count(RiskResult::ShortLimit) + e.count(RiskResult::OpenOrderLimit) +
                  e.count(RiskResult::GrossExposure) >
              0);  // the limits were actually reached
        return 0;
    });
}

// Two strategies, one account: each would be allowed its 3,000 shares on its own; together they
// may hold 5,000. Interleaved in one thread, as two pipelines in one process would be.
class BuyUpTo final : public Strategy {
public:
    explicit BuyUpTo(Qty target) : target_(target) {}
    std::optional<OrderIntent> on_market(const MarketState&, const PositionView& p) override {
        const Qty need = target_ - p.filled_buy_qty - p.open_buy_qty;
        if (need <= 0) return std::nullopt;
        return buy(std::min<Qty>(need, 500));
    }

private:
    Qty target_;
};

void test_two_pipelines_share_one_account() {
    RiskLimits l = loose();
    l.max_order_qty = 500;
    l.max_long_qty = 5'000;
    RiskEngine account(l);
    account.reserve(1'024);
    BuyUpTo s1(3'000), s2(3'000);
    Pipeline p1(s1, account, std::make_unique<ExchangeSim>());
    Pipeline p2(s2, account, std::make_unique<ExchangeSim>());
    for (SeqNum i = 1; i <= 30; ++i) {
        p1.on_tick(tick(i));
        p2.on_tick(tick(i));
    }
    const Qty q1 = p1.oms().view(10'000).position, q2 = p2.oms().view(10'000).position;
    CHECK(q1 + q2 == 5'000 && q1 < 3'000 && q2 < 3'000);
    CHECK(account.exposure().position == 5'000 && account.count(RiskResult::LongLimit) > 0);
    CHECK(account.peak_worst_long() <= 5'000 && invariants(account));
}

}  // namespace

int main() {
    test_pass_reserves_at_once();
    test_boundaries();
    test_short_and_gross_boundaries();
    test_invalid_and_market_data();
    test_price_collar_and_b3();
    test_overflow_is_refused_not_wrapped();
    test_rate_limit();
    test_limits_are_validated();
    test_parent_limits();
    test_parent_check_prevents_over_execution();
    test_partial_fills_reduce_the_reservation();
    test_pending_cancel_keeps_the_reservation();
    test_filled_before_cancel_completes();
    test_reject_releases();
    test_uncertain_keeps_the_reservation();
    test_duplicate_reports_count_once();
    test_replace_reserves_the_worst_case();
    test_adopt_restored_orders();
    test_kill_switch_latches_until_reset();
    test_drawdown_trips();
    test_kill_switch_survives_restart();
    test_decision_log();
    test_atomics_alone_are_not_enough();
    test_concurrent_threads_never_exceed_limits();
    test_two_pipelines_share_one_account();
    return check_summary("test_risk");
}
