// MatchingEngine: validation, time in force, sessions, synthetic depth, reports, determinism,
// and the engine behind a real Pipeline + OMS.

#include "check.h"
#include "checked.h"
#include "matching_engine.h"
#include "pipeline.h"
#include "strategy.h"
#include "time_util.h"

#include <cstdint>
#include <limits>
#include <vector>

using namespace oms;

namespace {

constexpr std::int64_t kMidnight = 1'796'841'000;  // 2026-12-10 00:00 IST, seconds since epoch

Tick tick(SeqNum seq, std::int64_t sec_of_day, Price bid, Price ask, std::uint32_t volume = 0, int day = 0) {
    const std::int64_t s = kMidnight + day * 86'400 + sec_of_day;
    return Tick{seq, s * kNsPerSec, bid, ask, (bid + ask) / 2, volume};
}

constexpr std::int64_t k0930 = 9 * 3600 + 30 * 60;

BookConfig no_depth() {  // only participant orders in the book: every quantity is explicit
    BookConfig c;
    c.depth_levels = 0;
    c.capacity = 256;
    c.arena_bytes = 1u << 20;
    return c;
}

Order order(OrderId id, Side side, OrderType type, Qty qty, Price px = 0, TimeInForce tif = TimeInForce::Day) {
    Order o;
    o.id = id;
    o.side = side;
    o.type = type;
    o.qty = qty;
    o.limit_px = px;
    o.tif = tif;
    return o;
}
Order limit(OrderId id, Side side, Qty qty, Price px, TimeInForce tif = TimeInForce::Day) {
    return order(id, side, OrderType::Limit, qty, px, tif);
}
Order market(OrderId id, Side side, Qty qty) { return order(id, side, OrderType::Market, qty); }

std::vector<ExecReport> drain(MatchingEngine& e, SessionId s) {
    std::vector<ExecReport> out;
    e.poll_reports(s, out);
    return out;
}

bool is(const ExecReport& r, ExecType type, OrderId id, Qty qty, Price px, Qty leaves) {
    return r.type == type && r.order_id == id && r.last_qty == qty && r.last_px == px && r.leaves_qty == leaves;
}

// ------------------------------------------------------------------ required scenarios

void test_market_order_fills_at_one_level() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    CHECK(e.add_order(a, limit(1, Side::Sell, 100, 10'000)).leaves_qty == 100);

    const ExecutionSummary s = e.add_order(b, market(1, Side::Buy, 60));
    CHECK(s.accepted && s.executed_qty == 60 && s.notional == 600'000 && s.avg_px == 10'000);
    CHECK(s.leaves_qty == 0 && s.cancelled_qty == 0);

    const auto rb = drain(e, b);
    CHECK(rb.size() == 2);
    CHECK(is(rb[0], ExecType::Ack, 1, 0, 0, 60));
    CHECK(is(rb[1], ExecType::Fill, 1, 60, 10'000, 0));
    const auto ra = drain(e, a);  // the maker hears about its fill on its own session
    CHECK(ra.size() == 2 && is(ra[0], ExecType::Ack, 1, 0, 0, 100) && is(ra[1], ExecType::Fill, 1, 60, 10'000, 40));
    CHECK(e.book().depth_at(Side::Sell, 10'000) == 40);
}

void test_market_order_sweeps_levels() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(a, limit(1, Side::Sell, 100, 10'000));
    e.add_order(a, limit(2, Side::Sell, 100, 10'005));
    e.add_order(a, limit(3, Side::Sell, 100, 10'010));

    const ExecutionSummary s = e.add_order(b, market(1, Side::Buy, 250));
    CHECK(s.executed_qty == 250);
    CHECK(s.notional == 100 * 10'000 + 100 * 10'005 + 50 * 10'010);
    CHECK(s.avg_px == 10'004);  // 2'501'000 / 250 = 10'004
    const auto rb = drain(e, b);
    CHECK(rb.size() == 4);
    CHECK(is(rb[1], ExecType::Fill, 1, 100, 10'000, 150));
    CHECK(is(rb[2], ExecType::Fill, 1, 100, 10'005, 50));
    CHECK(is(rb[3], ExecType::Fill, 1, 50, 10'010, 0));
    CHECK(*e.book().best_ask() == 10'010 && e.book().depth_at(Side::Sell, 10'010) == 50);
}

void test_partial_fill_when_liquidity_runs_out() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(a, limit(1, Side::Sell, 300, 10'000));

    const ExecutionSummary s = e.add_order(b, market(1, Side::Buy, 500));
    CHECK(s.executed_qty == 300 && s.cancelled_qty == 200 && s.reason == ExecReason::IocRemainder);
    const auto rb = drain(e, b);
    CHECK(rb.size() == 3);
    CHECK(is(rb[1], ExecType::Fill, 1, 300, 10'000, 200));
    CHECK(is(rb[2], ExecType::Cancelled, 1, 200, 0, 0) && rb[2].reason == ExecReason::IocRemainder);
    CHECK(e.book().orders() == 0);

    // With nothing at all to trade against, the whole market order is cancelled.
    const ExecutionSummary none = e.add_order(b, market(2, Side::Buy, 10));
    CHECK(none.accepted && none.executed_qty == 0 && none.cancelled_qty == 10);
}

void test_limit_order_rests_then_fills_when_the_market_moves() {
    BookConfig c;  // synthetic depth on: 2 levels, 100 shares each
    c.depth_levels = 2;
    c.depth_bps = 0;
    c.depth_min_qty = 100;
    MatchingEngine e(c);
    const SessionId b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));

    const ExecutionSummary s = e.add_order(b, limit(1, Side::Buy, 50, 10'000));  // inside the spread: rests
    CHECK(s.accepted && s.executed_qty == 0 && s.leaves_qty == 50 && s.resting_id != 0);
    CHECK(*e.book().best_bid() == 10'000);  // now the best bid, ahead of synthetic 9'995
    auto r = drain(e, b);
    CHECK(r.size() == 1 && is(r[0], ExecType::Ack, 1, 0, 0, 50));

    e.on_tick(tick(2, k0930 + 60, 9'995, 10'005));  // unchanged market: still resting
    CHECK(drain(e, b).empty() && e.book().depth_at(Side::Buy, 10'000) == 50);

    e.on_tick(tick(3, k0930 + 120, 9'985, 9'995));  // the market falls through it
    r = drain(e, b);
    CHECK(r.size() == 1 && is(r[0], ExecType::Fill, 1, 50, 10'000, 0));  // at its own (resting) price
    CHECK(e.book().depth_at(Side::Buy, 10'000) == 0);
}

void test_price_time_priority_across_sessions() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session(), c = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(a, limit(1, Side::Buy, 10, 10'000));  // first in the queue
    e.add_order(b, limit(1, Side::Buy, 10, 10'000));
    e.add_order(b, limit(2, Side::Buy, 10, 9'990));   // worse price: last
    e.add_order(c, market(1, Side::Sell, 15));
    const auto ra = drain(e, a), rb = drain(e, b);
    CHECK(ra.size() == 2 && is(ra[1], ExecType::Fill, 1, 10, 10'000, 0));
    CHECK(rb.size() == 3 && is(rb[2], ExecType::Fill, 1, 5, 10'000, 5));
    CHECK(e.book().depth_at(Side::Buy, 9'990) == 10);
}

void test_cancel_resting_order() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(b, limit(1, Side::Buy, 30, 9'990));
    drain(e, b);
    CHECK(!e.cancel_order(a, 1));  // another session's id: not found
    CHECK(e.cancel_order(b, 1));
    const auto r = drain(e, b);
    CHECK(r.size() == 1 && is(r[0], ExecType::Cancelled, 1, 30, 0, 0) && r[0].reason == ExecReason::UserCancel);
    CHECK(e.book().orders() == 0);
    CHECK(!e.cancel_order(b, 1));   // already cancelled
    CHECK(!e.cancel_order(b, 99));  // never existed

    e.add_order(b, limit(2, Side::Sell, 10, 10'010));
    e.add_order(a, market(1, Side::Buy, 10));  // fills order 2 completely
    CHECK(!e.cancel_order(b, 2));               // nothing left to cancel
}

void test_duplicate_order_id() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    CHECK(e.add_order(b, limit(7, Side::Buy, 10, 9'990)).accepted);
    const ExecutionSummary dup = e.add_order(b, limit(7, Side::Buy, 20, 9'985));
    CHECK(!dup.accepted && dup.reason == ExecReason::DuplicateId);
    auto r = drain(e, b);
    CHECK(r.size() == 2 && r[1].type == ExecType::Reject && r[1].order_id == 7 && r[1].reason == ExecReason::DuplicateId);
    CHECK(e.book().depth_at(Side::Buy, 9'990) == 10 && e.book().depth_at(Side::Buy, 9'985) == 0);  // first untouched

    CHECK(e.add_order(b, limit(0, Side::Buy, 10, 9'990)).reason == ExecReason::DuplicateId);  // 0 is never valid
    CHECK(e.add_order(a, limit(7, Side::Buy, 10, 9'990)).accepted);  // ids are per session

    // An id used by a rejected order is used up too.
    CHECK(e.add_order(b, limit(8, Side::Buy, 0, 9'990)).reason == ExecReason::InvalidQty);
    CHECK(e.add_order(b, limit(8, Side::Buy, 10, 9'990)).reason == ExecReason::DuplicateId);
}

void test_invalid_price_or_quantity() {
    BookConfig c = no_depth();
    c.max_order_qty = 1'000;
    c.max_price = 1'000'000;
    MatchingEngine e(c);
    const SessionId b = e.open_session();

    CHECK(e.add_order(b, market(1, Side::Buy, 10)).reason == ExecReason::NoMarket);  // no tick yet
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    OrderId id = 2;
    for (const Qty q : {Qty{0}, Qty{-5}, Qty{1'001}}) {
        CHECK(e.add_order(b, market(id++, Side::Buy, q)).reason == ExecReason::InvalidQty);
    }
    for (const Price px : {Price{0}, Price{-5}, Price{10'003}, Price{1'000'005}}) {  // 10'003 is off the 5-paise grid
        CHECK(e.add_order(b, limit(id++, Side::Buy, 10, px)).reason == ExecReason::InvalidPrice);
    }
    CHECK(e.add_order(b, limit(id++, Side::Buy, 1'000, 1'000'000)).accepted);  // both at the maximum: fine
    CHECK(e.stats().rejects == 8);
    CHECK(e.book().orders() == 1);

    // A configuration whose worst-case notional cannot be represented is refused up front.
    BookConfig huge = no_depth();
    huge.max_price = std::numeric_limits<Price>::max() / 2;
    huge.max_order_qty = 3;
    CHECK_THROWS(MatchingEngine{huge});
}

void test_checked_arithmetic() {
    std::int64_t out = 0;
    CHECK(checked_mul(3'000'000'000, 3'000'000'000, out) && out == 9'000'000'000'000'000'000);  // 9e18 fits
    CHECK(!checked_mul(4'000'000'000, 4'000'000'000, out));  // 1.6e19 does not (max ~9.22e18)
    CHECK(!checked_mul(std::numeric_limits<std::int64_t>::min(), -1, out));
    CHECK(checked_mul(1'000'000, 1'000'000, out) && out == 1'000'000'000'000);
    CHECK(!checked_add(std::numeric_limits<std::int64_t>::max(), 1, out));
    CHECK(checked_add(-5, 5, out) && out == 0);
}

void test_deterministic_replay() {
    // A scripted day: synthetic depth from volume, three sessions sending random orders.
    const auto run = [](std::uint64_t seed) {
        BookConfig c;
        c.depth_levels = 3;
        c.depth_bps = 50;
        c.capacity = 1'024;
        c.arena_bytes = 1u << 20;
        MatchingEngine e(c);
        const SessionId s[3] = {e.open_session(), e.open_session(), e.open_session()};
        std::uint64_t x = seed;
        const auto rnd = [&x](std::uint64_t n) {  // xorshift64: portable and deterministic
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            return x % n;
        };
        std::vector<ExecReport> all;
        OrderId id = 1;
        Price mid = 100'000;
        for (SeqNum seq = 1; seq <= 300; ++seq) {
            mid += 5 * (static_cast<Price>(rnd(5)) - 2);
            e.on_tick(tick(seq, k0930 + static_cast<std::int64_t>(seq), mid - 5, mid + 5,
                           static_cast<std::uint32_t>(rnd(20'000))));
            for (int k = 0; k < 3; ++k) {
                const Side side = rnd(2) ? Side::Buy : Side::Sell;
                const Qty q = 1 + static_cast<Qty>(rnd(400));
                if (rnd(2)) {
                    e.add_order(s[k], market(id++, side, q));
                } else {
                    const Price px = mid + 5 * (static_cast<Price>(rnd(9)) - 4);
                    const auto tif = static_cast<TimeInForce>(rnd(3));
                    e.add_order(s[k], limit(id++, side, q, px, tif));
                }
                if (rnd(4) == 0) e.cancel_order(s[k], id - 1 - rnd(5));
            }
            for (const SessionId sid : s) e.poll_reports(sid, all);
        }
        return all;
    };
    const auto same = [](const std::vector<ExecReport>& a, const std::vector<ExecReport>& b) {
        if (a.size() != b.size()) return false;
        for (std::size_t i = 0; i < a.size(); ++i) {
            if (a[i].type != b[i].type || a[i].order_id != b[i].order_id || a[i].last_qty != b[i].last_qty ||
                a[i].last_px != b[i].last_px || a[i].leaves_qty != b[i].leaves_qty || a[i].reason != b[i].reason ||
                a[i].ts_ns != b[i].ts_ns) {
                return false;
            }
        }
        return true;
    };
    const auto r1 = run(7), r2 = run(7), r3 = run(8);
    CHECK(r1.size() > 1'000);  // the script really traded
    CHECK(same(r1, r2));       // same input, same output, field for field
    CHECK(!same(r1, r3));      // and the comparison can tell runs apart
}

// ------------------------------------------------------------------ time in force

void test_ioc_and_fok() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(a, limit(1, Side::Sell, 50, 10'000));
    e.add_order(a, limit(2, Side::Sell, 50, 10'010));

    // IOC limit: takes what it can up to its limit, cancels the rest, never rests.
    ExecutionSummary s = e.add_order(b, limit(1, Side::Buy, 100, 10'005, TimeInForce::Ioc));
    CHECK(s.executed_qty == 50 && s.cancelled_qty == 50 && s.leaves_qty == 0);
    CHECK(!e.book().best_bid());

    // FOK that cannot fill in full: nothing trades, the book is untouched.
    drain(e, b);
    s = e.add_order(b, limit(2, Side::Buy, 60, 10'010, TimeInForce::Fok));
    CHECK(s.accepted && s.executed_qty == 0 && s.cancelled_qty == 60 && s.reason == ExecReason::FokUnfillable);
    const auto r = drain(e, b);
    CHECK(r.size() == 2 && r[1].type == ExecType::Cancelled && r[1].reason == ExecReason::FokUnfillable);
    CHECK(e.book().depth_at(Side::Sell, 10'010) == 50);

    // FOK that can: fills in full.
    s = e.add_order(b, limit(3, Side::Buy, 50, 10'010, TimeInForce::Fok));
    CHECK(s.executed_qty == 50 && s.cancelled_qty == 0 && e.book().orders() == 0);

    // A market order with FOK is all-or-nothing too.
    s = e.add_order(b, order(4, Side::Buy, OrderType::Market, 1, 0, TimeInForce::Fok));
    CHECK(s.cancelled_qty == 1 && s.reason == ExecReason::FokUnfillable);
}

void test_day_orders_expire_at_the_end_of_the_day() {
    MatchingEngine e(no_depth());
    const SessionId b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(b, limit(1, Side::Buy, 10, 9'990));
    e.add_order(b, limit(2, Side::Sell, 20, 10'020));
    drain(e, b);
    e.on_tick(tick(2, 15 * 3600, 9'995, 10'005));  // same day: still there
    CHECK(e.book().orders() == 2);

    e.on_tick(tick(3, k0930, 9'995, 10'005, 0, 1));  // next day
    const auto r = drain(e, b);
    CHECK(r.size() == 2);
    CHECK(is(r[0], ExecType::Cancelled, 1, 10, 0, 0) && r[0].reason == ExecReason::Expired);  // oldest first
    CHECK(is(r[1], ExecType::Cancelled, 2, 20, 0, 0));
    CHECK(e.book().orders() == 0 && e.stats().expired == 2);
    CHECK(e.add_order(b, limit(1, Side::Buy, 10, 9'990)).accepted);  // ids start over each day
}

// ------------------------------------------------------------------ sessions

void test_closing_a_session_cancels_its_orders() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(a, limit(1, Side::Sell, 10, 10'000));
    e.add_order(b, limit(1, Side::Sell, 10, 10'005));
    e.close_session(a);
    CHECK(!e.session_open(a) && e.book().orders() == 1 && drain(e, a).empty());
    CHECK(!e.add_order(a, market(2, Side::Buy, 5)).accepted);  // nobody to answer: ignored
    const ExecutionSummary s = e.add_order(b, market(2, Side::Buy, 5));  // b's own order is the only one left...
    CHECK(s.executed_qty == 0 && e.stats().self_trade_cancels == 1);      // ...and b never trades with itself
}

void test_self_trade_prevention() {
    MatchingEngine e(no_depth());
    const SessionId a = e.open_session(), b = e.open_session();
    e.on_tick(tick(1, k0930, 9'995, 10'005));
    e.add_order(a, limit(1, Side::Sell, 10, 10'000));
    e.add_order(b, limit(1, Side::Sell, 10, 10'005));
    drain(e, a);
    const ExecutionSummary s = e.add_order(a, market(2, Side::Buy, 15));
    CHECK(s.executed_qty == 10 && s.avg_px == 10'005);  // skipped its own order, traded b's
    const auto r = drain(e, a);
    CHECK(r.size() == 4);
    CHECK(r[1].type == ExecType::Cancelled && r[1].order_id == 1 && r[1].reason == ExecReason::SelfTrade);
    CHECK(r[2].type == ExecType::Fill && r[2].order_id == 2 && r[2].last_px == 10'005);
    CHECK(r[3].type == ExecType::Cancelled && r[3].order_id == 2 && r[3].last_qty == 5);
}

// ------------------------------------------------------------------ market data

void test_synthetic_depth_model() {
    BookConfig c;
    c.depth_levels = 3;
    c.depth_bps = 100;  // 1% of the bar's volume per level
    c.depth_min_qty = 100;
    MatchingEngine e(c);
    e.on_tick(tick(1, k0930, 9'995, 10'005, 50'000));
    const OrderBook& b = e.book();
    CHECK(b.levels(Side::Sell) == 3 && b.levels(Side::Buy) == 3);
    CHECK(b.depth_at(Side::Sell, 10'005) == 500 && b.depth_at(Side::Sell, 10'015) == 500);
    CHECK(b.depth_at(Side::Buy, 9'995) == 500 && b.depth_at(Side::Buy, 9'985) == 500);

    // Next tick: the old synthetic orders are replaced, not added to.
    e.on_tick(tick(2, k0930 + 60, 10'005, 10'015, 0));  // zero volume -> the minimum
    CHECK(b.depth_at(Side::Sell, 10'005) == 0 && b.depth_at(Side::Sell, 10'015) == 100);
    CHECK(b.depth_at(Side::Buy, 9'995) == 100 && b.orders() == 6);

    const SessionId s = e.open_session();
    const ExecutionSummary x = e.add_order(s, market(1, Side::Buy, 250));
    CHECK(x.executed_qty == 250 && x.avg_px == (100 * 10'015 + 100 * 10'020 + 50 * 10'025 + 125) / 250);
    CHECK(e.stats().synthetic_qty == 250);
}

void test_bad_and_stale_ticks_are_ignored() {
    BookConfig c = no_depth();
    MatchingEngine e(c);
    const SessionId b = e.open_session();
    e.on_tick(tick(5, k0930, 9'995, 10'005));
    e.on_tick(tick(5, k0930, 9'995, 10'005));  // same seq again (another pipeline's call)
    e.on_tick(tick(4, k0930, 9'995, 10'005));  // older
    CHECK(e.stats().ticks_applied == 1 && e.stats().ticks_ignored == 2);

    // Bug B1: a tick with ask 0 must not be treated as a market at 0.
    BookConfig d;
    d.depth_levels = 1;
    MatchingEngine f(d);
    const SessionId p = f.open_session();
    f.on_tick(tick(1, k0930, 9'995, 10'005));
    f.add_order(p, limit(1, Side::Buy, 10, 10'000));
    drain(f, p);
    Tick bad = tick(2, k0930 + 60, 9'995, 0);
    f.on_tick(bad);
    CHECK(f.stats().ticks_bad == 1 && drain(f, p).empty() && f.book().depth_at(Side::Buy, 10'000) == 10);
    (void)b;
}

// ------------------------------------------------------------------ through Pipeline + OMS

void test_pipeline_with_partial_fills_completes_the_schedule() {
    BookConfig c;
    c.depth_levels = 2;
    c.depth_bps = 0;
    c.depth_min_qty = 50;  // 100 shares visible per side per tick: children of 300 fill in part
    MatchingEngine e(c);

    // 2,000 shares over 10 one-minute buckets from 09:15, children up to 300 shares.
    ScheduleStrategy st(Side::Buy, build_schedule(2'000, 9 * 3600 + 15 * 60, 60, std::vector<Qty>(10, 1)),
                        9 * 3600 + 25 * 60, 300);
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 2'000;
    Pipeline p(st, limits, std::make_unique<BookGateway>(e));
    for (SeqNum i = 1; i <= 1'200; ++i) {  // one tick per second, 09:15 to 09:35
        p.on_tick(tick(i, 9 * 3600 + 15 * 60 + static_cast<std::int64_t>(i), 100'000 - 5, 100'000 + 5, 0));
    }
    const OmsStats& s = p.oms().stats();
    CHECK(s.bought_qty == 2'000);   // the schedule completed despite partial fills
    CHECK(s.cancels > 0 && s.cancelled_qty > 0);  // ... which really happened
    CHECK(s.anomalies == 0 && p.oms().open_orders() == 0);
    CHECK(p.oms().view(100'000).open_buy_qty == 0);  // cancelled remainders released
    // Average price: the first level (ask) and the second (ask + 5 paise) both used.
    const Price avg = (s.buy_notional + s.bought_qty / 2) / s.bought_qty;
    CHECK(avg > 100'005 && avg <= 100'010);
}

}  // namespace

int main() {
    test_market_order_fills_at_one_level();
    test_market_order_sweeps_levels();
    test_partial_fill_when_liquidity_runs_out();
    test_limit_order_rests_then_fills_when_the_market_moves();
    test_price_time_priority_across_sessions();
    test_cancel_resting_order();
    test_duplicate_order_id();
    test_invalid_price_or_quantity();
    test_checked_arithmetic();
    test_deterministic_replay();
    test_ioc_and_fok();
    test_day_orders_expire_at_the_end_of_the_day();
    test_closing_a_session_cancels_its_orders();
    test_self_trade_prevention();
    test_synthetic_depth_model();
    test_bad_and_stale_ticks_are_ignored();
    test_pipeline_with_partial_fills_completes_the_schedule();
    return check_summary("matching_engine");
}
