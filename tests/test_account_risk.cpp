// Account-level risk across instruments (upgrade Phase 6).
#include "account_risk.h"
#include "check.h"
#include "oms.h"
#include "rng.h"

#include <cstdio>
#include <string>
#include <vector>

using namespace oms;

namespace {

constexpr TimestampNs kNow = 1'000'000'000;

MarketState market(Price last, TimestampNs ts = kNow) {
    MarketState m;
    m.valid = true;
    m.bid = last - 5;
    m.ask = last + 5;
    m.last = last;
    m.ts_ns = ts;
    return m;
}

OrderIntent buy(Qty q) { return OrderIntent{Side::Buy, OrderType::Market, q, 0, TimeInForce::Day}; }
OrderIntent sell(Qty q) { return OrderIntent{Side::Sell, OrderType::Market, q, 0, TimeInForce::Day}; }

RiskLimits loose_symbol() {
    RiskLimits l;
    l.max_order_qty = 1'000'000;
    l.max_order_notional = kNoLimit;
    l.max_long_qty = 1'000'000;
    l.max_short_qty = 1'000'000;
    l.max_gross_notional = kNoLimit;
    l.max_open_orders = 1'000;
    l.max_orders_per_window = kNoLimit;
    l.max_loss = kNoLimit;
    return l;
}

AccountLimits loose_account() {
    AccountLimits a;
    a.max_gross_notional = kNoLimit;
    a.max_open_orders = 1'000;
    return a;
}

InstrumentMaster universe(std::size_t n) {
    InstrumentMaster m;
    for (std::size_t i = 1; i <= n; ++i) m.add("S" + std::to_string(i), 5, 1, 0, DataOrigin::Synthetic);
    return m;
}

// One (client, instrument) book: an OMS whose orders the AccountRisk pair reserves for.
struct Book {
    AccountRisk& risk;
    PairId pair;
    OMS oms;
    std::vector<ReservationId> res;
    ExecId exec = 0;

    AccountDecision send(const OrderIntent& i, Price last, TimestampNs now = kNow) {
        const AccountDecision d = risk.check_and_reserve(pair, 0, i, market(last, now), false, now);
        if (d.result == AccountResult::Pass) {
            oms.on_new_order(i, now);
            res.push_back(d.id);
        }
        return d;
    }
    void apply(const ExecReport& r) {
        oms.on_exec_report(r);
        risk.sync(pair, res[r.order_id - 1], *oms.find(r.order_id));
    }
    ExecReport rep(ExecType t, OrderId id, Qty last_qty, Price px) {
        const Order& o = *oms.find(id);
        ExecReport r;
        r.type = t;
        r.order_id = id;
        r.exec_id = ++exec;
        r.exch_order_id = 1'000 + id;
        r.last_qty = last_qty;
        r.last_px = px;
        r.order_qty = o.qty;
        r.ts_ns = kNow;
        r.cum_qty = o.cum_qty + (t == ExecType::Fill ? last_qty : 0);
        r.leaves_qty = t == ExecType::Fill ? o.qty - r.cum_qty : (t == ExecType::Ack ? o.qty - o.cum_qty : 0);
        return r;
    }
    void ack(OrderId id) { apply(rep(ExecType::Ack, id, 0, 0)); }
    void fill(OrderId id, Qty q, Price px) { apply(rep(ExecType::Fill, id, q, px)); }
    void cancel(OrderId id) {
        const Order& o = *oms.find(id);
        apply(rep(ExecType::Cancelled, id, o.qty - o.cum_qty, 0));
    }
    void reject(OrderId id) { apply(rep(ExecType::Reject, id, 0, 0)); }
};

bool invariants(const AccountRisk& r) {
    std::string why;
    if (r.check_invariants(&why)) return true;
    std::fprintf(stderr, "    account invariant broken: %s\n", why.c_str());
    return false;
}

void test_unknown_pair_and_ids() {
    const InstrumentMaster m = universe(2);
    AccountRisk r(m, loose_symbol());
    const ClientId c = r.add_account("c1", loose_account());
    CHECK(r.pair(c, 3) == kNoPair);          // invalid instrument
    CHECK(r.pair(c, kNoInstrument) == kNoPair);
    CHECK(r.pair(2, 1) == kNoPair);          // invalid client
    CHECK(r.pair(kNoClient, 1) == kNoPair);
    CHECK(r.pair(c, 1) == r.pair(c, 1));     // created once
    CHECK(r.check_and_reserve(99, 0, buy(1), market(10'000), false, kNow).result == AccountResult::UnknownPair);
    RiskResult why = RiskResult::Pass;
    CHECK(r.register_parent(99, Side::Buy, 10, kNow, &why) == kInvalidParent && why == RiskResult::ParentUnknown);
    AccountLimits bad;
    bad.max_open_orders = 0;
    CHECK_THROWS(r.add_account("bad", bad));
}

// The heart of it: orders on different instruments, each fine for its own pair, cannot together
// exceed the account's gross limit.
void test_shared_gross_limit_across_symbols() {
    const InstrumentMaster m = universe(3);
    AccountRisk r(m, loose_symbol());
    AccountLimits a = loose_account();
    a.max_gross_notional = 3 * 100 * 10'005;  // room for exactly three 100-share buys at Rs 100.05
    const ClientId c = r.add_account("c1", a);
    Book b1{r, r.pair(c, 1), {}, {}}, b2{r, r.pair(c, 2), {}, {}}, b3{r, r.pair(c, 3), {}, {}};
    CHECK(b1.send(buy(100), 10'000).result == AccountResult::Pass);
    CHECK(b2.send(buy(100), 10'000).result == AccountResult::Pass);
    CHECK(b3.send(buy(100), 10'000).result == AccountResult::Pass);
    CHECK(r.exposure(c).gross_notional == a.max_gross_notional);
    const AccountDecision d = b1.send(buy(1), 10'000);      // pair 1 alone would allow it
    CHECK(d.result == AccountResult::GrossExposure);
    CHECK(b2.send(sell(1), 10'000).result == AccountResult::GrossExposure);  // gross counts both sides
    CHECK(r.pair_risk(b1.pair).exposure().reserved_buy_qty == 100);         // refusal reserved nothing
    CHECK(r.peak_gross(c) <= a.max_gross_notional);
    CHECK(invariants(r));
    // A confirmed cancel releases the reservation: room again.
    b3.ack(1);
    b3.cancel(1);
    CHECK(r.exposure(c).gross_notional == 2 * 100 * 10'005);
    CHECK(b1.send(buy(100), 10'000).result == AccountResult::Pass);
    CHECK(invariants(r));
}

void test_clients_are_independent() {
    const InstrumentMaster m = universe(2);
    AccountRisk r(m, loose_symbol());
    AccountLimits a = loose_account();
    a.max_gross_notional = 100 * 10'005;
    const ClientId c1 = r.add_account("c1", a), c2 = r.add_account("c2", a);
    Book x{r, r.pair(c1, 1), {}, {}}, y{r, r.pair(c2, 1), {}, {}};
    CHECK(x.send(buy(100), 10'000).result == AccountResult::Pass);
    CHECK(x.send(buy(1), 10'000).result == AccountResult::GrossExposure);
    CHECK(y.send(buy(100), 10'000).result == AccountResult::Pass);  // c2 has its own limit
    x.ack(1);
    x.fill(1, 100, 10'005);
    CHECK(r.pair_risk(x.pair).exposure().position == 100 && r.pair_risk(y.pair).exposure().position == 0);
    CHECK(r.exposure(c2).pnl == 0 && invariants(r));
}

void test_partial_fills_and_uncertain_keep_reservations_right() {
    const InstrumentMaster m = universe(2);
    AccountRisk r(m, loose_symbol());
    const ClientId c = r.add_account("c1", loose_account());
    Book b{r, r.pair(c, 1), {}, {}};
    CHECK(b.send(buy(100), 10'000).result == AccountResult::Pass);
    b.ack(1);
    b.fill(1, 40, 10'005);
    // 40 filled (valued at the mark 10,000) + 60 still reserved at 10,005.
    CHECK(r.exposure(c).gross_notional == 40 * 10'000 + 60 * 10'005);
    CHECK(r.exposure(c).open_orders == 1);
    b.oms.mark_all_uncertain();  // link lost: the remainder may still fill
    r.sync(b.pair, b.res[0], *b.oms.find(1));
    CHECK(r.exposure(c).gross_notional == 40 * 10'000 + 60 * 10'005 && r.exposure(c).open_orders == 1);
    CHECK(invariants(r));
}

void test_open_orders_and_rate_across_symbols() {
    const InstrumentMaster m = universe(3);
    AccountRisk r(m, loose_symbol());
    AccountLimits a = loose_account();
    a.max_open_orders = 2;
    a.max_orders_per_window = 3;
    a.rate_window_ns = 1'000'000'000;
    const ClientId c = r.add_account("c1", a);
    Book b1{r, r.pair(c, 1), {}, {}}, b2{r, r.pair(c, 2), {}, {}}, b3{r, r.pair(c, 3), {}, {}};
    CHECK(b1.send(buy(1), 10'000).result == AccountResult::Pass);
    CHECK(b2.send(buy(1), 10'000).result == AccountResult::Pass);
    CHECK(b3.send(buy(1), 10'000).result == AccountResult::OpenOrderLimit);
    b1.ack(1);
    b1.fill(1, 1, 10'000);
    CHECK(b3.send(buy(1), 10'000).result == AccountResult::Pass);  // third approval in the window
    b2.ack(1);
    b2.fill(1, 1, 10'000);
    CHECK(b1.send(buy(1), 10'000, kNow + 500'000'000).result == AccountResult::RateLimit);  // 4th within 1 s
    CHECK(b1.send(buy(1), 10'000, kNow + 1'000'000'000).result == AccountResult::Pass);     // window moved on
    CHECK(r.peak_open(c) <= 2 && invariants(r));
}

void test_loss_limit_kills_the_account() {
    const InstrumentMaster m = universe(2);
    AccountRisk r(m, loose_symbol());
    AccountLimits a = loose_account();
    a.max_loss = 1'000 * kPaisePerRupee;
    const ClientId c = r.add_account("c1", a);
    Book b1{r, r.pair(c, 1), {}, {}}, b2{r, r.pair(c, 2), {}, {}};
    CHECK(b1.send(buy(1'000), 10'000).result == AccountResult::Pass);
    b1.ack(1);
    b1.fill(1, 1'000, 10'000);
    // Instrument 1 drops Rs 1.50: a Rs 1,500 loss, seen when pair 1 is next checked.
    CHECK(b1.send(buy(1), 9'850).result == AccountResult::LossLimit);
    CHECK(r.killed(c));
    CHECK(b2.send(buy(1), 20'000).result == AccountResult::KillSwitch);  // every instrument, not only the losing one
    CHECK(!r.reset_kill_switch(c, "  ", kNow));
    CHECK(r.reset_kill_switch(c, "loss reviewed", kNow) && !r.killed(c));
    CHECK(invariants(r));
}

void test_symbol_refusal_passes_through_untouched() {
    const InstrumentMaster m = universe(1);
    RiskLimits s = loose_symbol();
    s.max_order_qty = 50;
    AccountRisk r(m, s);
    const ClientId c = r.add_account("c1", loose_account());
    Book b{r, r.pair(c, 1), {}, {}};
    const AccountDecision d = b.send(buy(51), 10'000);
    CHECK(d.result == AccountResult::SymbolRefused && d.symbol == RiskResult::OrderQtyTooLarge && d.id == 0);
    CHECK(r.exposure(c).gross_notional == 0 && r.exposure(c).open_orders == 0);
    CHECK(r.symbol_count(RiskResult::OrderQtyTooLarge) == 1 && r.count(AccountResult::SymbolRefused) == 1);
    MarketState stale = market(10'000);
    CHECK(r.check_and_reserve(b.pair, 0, buy(1), stale, true, kNow).symbol == RiskResult::StaleMarketData);
    CHECK(invariants(r));
}

void test_overflow_is_refused() {
    const InstrumentMaster m = universe(1);
    AccountRisk r(m, loose_symbol());
    const ClientId c = r.add_account("c1", loose_account());
    Book b{r, r.pair(c, 1), {}, {}};
    const OrderIntent huge{Side::Buy, OrderType::Limit, 4'000'000'000'000LL, 4'000'000'000'000LL, TimeInForce::Day};
    CHECK(r.check_and_reserve(b.pair, 0, huge, market(10'000), false, kNow).result == AccountResult::Overflow);
    CHECK(r.exposure(c).gross_notional == 0 && invariants(r));
}

// Many orders, fills, cancels and rejects across instruments and clients: the totals always
// equal the sum of the pairs, and the gross at approval never passes the limit.
void test_random_sequence_keeps_invariants() {
    const InstrumentMaster m = universe(5);
    AccountRisk r(m, loose_symbol());
    AccountLimits a = loose_account();
    a.max_gross_notional = 20 * 100 * 10'000;
    const ClientId c1 = r.add_account("c1", a), c2 = r.add_account("c2", a);
    std::vector<Book> books;
    books.reserve(10);
    for (ClientId c : {c1, c2}) {
        for (InstrumentId i = 1; i <= 5; ++i) books.push_back(Book{r, r.pair(c, i), {}, {}});
    }
    SplitMix64 rng(7);
    std::uint64_t passes = 0, refusals = 0;
    bool ok = true;
    for (int step = 0; step < 4'000; ++step) {
        Book& b = books[rng.below(books.size())];
        const Price last = 9'000 + static_cast<Price>(rng.below(400)) * 5;
        const std::uint64_t what = rng.below(10);
        if (what < 5) {
            const Qty q = 1 + static_cast<Qty>(rng.below(100));
            const AccountDecision d = b.send(rng.below(2) ? buy(q) : sell(q), last);
            if (d.result == AccountResult::Pass) {
                ++passes;
                if (rng.below(2) == 0) b.ack(b.oms.order_count());  // the rest stay PENDING_NEW for now
            } else {
                ++refusals;
            }
        } else if (b.oms.order_count() > 0) {
            const OrderId id = 1 + rng.below(b.oms.order_count());
            const Order& o = *b.oms.find(id);
            if (!o.is_open()) continue;
            if (what == 9 && o.status == OrderStatus::PendingNew) {
                b.reject(id);  // only an unacknowledged order can be rejected
                continue;
            }
            if (o.status == OrderStatus::PendingNew) b.ack(id);
            if (what < 8) b.fill(id, 1 + static_cast<Qty>(rng.below(static_cast<std::uint64_t>(o.leaves()))), last);
            else b.cancel(id);
        }
        if (step % 97 == 0) ok = ok && invariants(r);
    }
    CHECK(ok && invariants(r));
    CHECK(passes > 100 && refusals > 0);  // the limit did bind
    std::uint64_t anomalies = 0;
    for (const Book& b : books) anomalies += b.oms.stats().anomalies;
    CHECK(anomalies == 0);
    CHECK(r.peak_gross(c1) <= a.max_gross_notional && r.peak_gross(c2) <= a.max_gross_notional);
    CHECK(r.count(AccountResult::GrossExposure) > 0);
}

}  // namespace

int main() {
    test_unknown_pair_and_ids();
    test_shared_gross_limit_across_symbols();
    test_clients_are_independent();
    test_partial_fills_and_uncertain_keep_reservations_right();
    test_open_orders_and_rate_across_symbols();
    test_loss_limit_kills_the_account();
    test_symbol_refusal_passes_through_untouched();
    test_overflow_is_refused();
    test_random_sequence_keeps_invariants();
    return check_summary("account_risk");
}
