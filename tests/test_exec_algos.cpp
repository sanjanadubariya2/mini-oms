// Upgrade Phase 7: POV, iceberg, passive, VWAP profiles, the conservative fill rule, look-ahead.
#include "check.h"
#include "csv_loader.h"
#include "exec_algos.h"
#include "matching_engine.h"
#include "pipeline.h"
#include "session.h"
#include "threaded_session.h"
#include "time_util.h"

#include <cstdint>
#include <memory>
#include <vector>

using namespace oms;

namespace {

constexpr std::int64_t kMidnight = 1'796'841'000;  // 2026-12-10 00:00 IST, seconds since epoch
constexpr std::int32_t k0930 = 9 * 3600 + 30 * 60;
constexpr std::int32_t k1500 = 15 * 3600;

Tick tick(SeqNum seq, std::int64_t sec_of_day, Price bid, Price ask, std::uint32_t volume = 0, int day = 0) {
    const std::int64_t s = kMidnight + day * 86'400 + sec_of_day;
    return Tick{seq, s * kNsPerSec, bid, ask, (bid + ask) / 2, volume};
}

ParentOrder parent(Qty qty, Qty max_child = 500, Urgency u = Urgency::Medium) {
    ParentOrder p;
    p.qty = qty;
    p.max_child = max_child;
    p.urgency = u;
    return p;
}

RiskLimits limits_for(Qty qty, Qty max_child = 500) {
    RiskLimits l;
    l.max_order_qty = max_child;
    l.max_long_qty = l.max_short_qty = qty;
    l.max_parent_qty = qty;
    return l;
}

BookConfig depth(int levels, Qty min_qty, PassiveFill rule = PassiveFill::AtPrice) {
    BookConfig c;
    c.depth_levels = levels;
    c.depth_bps = 0;
    c.depth_min_qty = min_qty;
    c.capacity = 4'096;
    c.arena_bytes = 1u << 20;
    c.passive_fill = rule;
    return c;
}

// One tick per minute from 09:15 to 15:29, flat price, `vol` shares per minute.
std::vector<Tick> day_of_minutes(std::uint32_t vol, Price mid = 100'000, int day = 0, SeqNum seq0 = 1) {
    std::vector<Tick> v;
    for (std::int64_t m = 0; m < 375; ++m) {
        v.push_back(tick(seq0 + static_cast<SeqNum>(m), 9 * 3600 + 15 * 60 + m * 60, mid - 5, mid + 5, vol, day));
    }
    return v;
}

// Feeds a pipeline and checks, after every tick, the things that must always hold.
struct Run {
    std::size_t max_open = 0;
    bool over_parent = false;
};
Run feed(Pipeline& p, const std::vector<Tick>& ticks, Qty parent_qty) {
    Run r;
    for (const Tick& t : ticks) {
        p.on_tick(t);
        r.max_open = std::max(r.max_open, p.oms().open_orders());
        const PositionView v = p.oms().view(t.last);
        if (v.filled_buy_qty + v.open_buy_qty > parent_qty) r.over_parent = true;
    }
    return r;
}

// ------------------------------------------------------------------ POV

void test_pov_target_arithmetic() {
    CHECK(PovStrategy::pov_target(9'990, 10) == 10);         // 0.1% of the total = 10 of 10,000
    CHECK(PovStrategy::pov_target(1'000'000, 1'000) == 111'111);  // 10%: ours / (ext + ours) = 0.1
    CHECK(PovStrategy::pov_target(0, 10) == 0);
    CHECK_THROWS(PovStrategy(parent(100), PovParams{0, 10, 1800, 60, 1, false}));
    CHECK_THROWS(PovStrategy(parent(100), PovParams{20, 10, 1800, 60, 1, false}));  // max below rate
}

void test_pov_follows_external_volume_only() {
    PovParams pp;
    pp.rate_bps = pp.max_rate_bps = 1'000;  // 10%
    PovStrategy pov(parent(100'000, 1'000), pp);
    PositionView pos;
    MarketState m;
    m.valid = true;
    m.bid = 99'995;
    m.ask = 100'005;
    m.ts_ns = (kMidnight + 9 * 3600 + 20 * 60) * kNsPerSec;  // before the window
    m.cum_volume = 50'000;
    CHECK(!pov.on_market(m, pos));                           // volume before 09:30 does not count
    m.ts_ns = (kMidnight + k0930) * kNsPerSec;
    m.cum_volume = 59'000;                                   // 9,000 printed in the first bar
    auto i = pov.on_market(m, pos);
    CHECK(i && i->qty == 1'000 && i->type == OrderType::Market);  // 9,000 / 9 = 1,000
    pos.open_buy_qty = 1'000;                                // still working
    m.ts_ns += 60 * kNsPerSec;
    CHECK(!pov.on_market(m, pos));                           // quiet tick: nothing new
    m.cum_volume = 68'000;                                   // 18,000 external: target 2,000
    i = pov.on_market(m, pos);
    CHECK(i && i->qty == 1'000);
    // The tape includes our 2,000 shares: they must not raise the target.
    pp.tape_includes_own = true;
    PovStrategy own(parent(100'000, 1'000), pp);
    PositionView pv;
    m.ts_ns = (kMidnight + k0930) * kNsPerSec;
    m.cum_volume = 9'000;
    CHECK(own.on_market(m, pv)->qty == 1'000);
    pv.filled_buy_qty = 1'000;
    m.ts_ns += 60 * kNsPerSec;
    m.cum_volume = 10'000;   // 1,000 more printed, all of it our own fill
    CHECK(!own.on_market(m, pv));
    CHECK(own.external_volume() == 9'000);
}

void test_pov_parent_limit() {
    ParentOrder po = parent(1'000);
    po.limit_px = 100'000;
    PovParams pp;
    pp.rate_bps = pp.max_rate_bps = 1'000;
    PovStrategy pov(po, pp);
    PositionView pos;
    MarketState m;
    m.valid = true;
    m.ts_ns = (kMidnight + k0930) * kNsPerSec;
    m.bid = 100'000;
    m.ask = 100'010;  // above the limit
    m.cum_volume = 9'000;
    CHECK(!pov.on_market(m, pos));
    m.ask = 100'000;
    const auto i = pov.on_market(m, pos);
    CHECK(i && i->type == OrderType::Limit && i->tif == TimeInForce::Ioc && i->limit_px == 100'000);
}

// Low participation all day: Low urgency underfills, Medium catches up some, High completes.
Qty pov_day(Urgency u) {
    MatchingEngine e(depth(5, 1'000));
    PovParams pp;
    pp.rate_bps = 10;      // 0.1% of 330 min x 5,000 sh ~ 1,650 shares
    pp.max_rate_bps = 30;
    PovStrategy pov(parent(3'000, 500, u), pp);
    Pipeline p(pov, limits_for(3'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 3'000);
    const Run r = feed(p, day_of_minutes(5'000), 3'000);
    CHECK(!r.over_parent);
    CHECK(p.oms().stats().anomalies == 0);
    return p.oms().stats().bought_qty;
}

void test_pov_deadline_by_urgency() {
    const Qty low = pov_day(Urgency::Low), med = pov_day(Urgency::Medium), high = pov_day(Urgency::High);
    CHECK(low > 1'500 && low < 1'800);
    CHECK(med > low && med < 3'000);
    CHECK(high == 3'000);
}

// ------------------------------------------------------------------ iceberg

void test_iceberg_one_child_at_a_time_and_replenishes() {
    MatchingEngine e(depth(5, 1'000));
    IcebergParams ip;
    ip.display_qty = 100;
    IcebergStrategy ice(parent(1'000, 500, Urgency::High), ip);  // High: each child is marketable
    Pipeline p(ice, limits_for(1'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 1'000);
    const Run r = feed(p, day_of_minutes(0), 1'000);
    CHECK(r.max_open <= 1);                       // never more than the visible part
    CHECK(!r.over_parent);
    CHECK(p.oms().stats().bought_qty == 1'000);
    CHECK(ice.children_sent() == 10 && ice.replenishments() == 9);
    for (const Fill& f : p.oms().fills()) CHECK(f.qty <= 100);
}

void test_iceberg_partial_fill_does_not_replenish() {
    MatchingEngine e(depth(1, 60));  // only 60 shares come through per tick
    IcebergParams ip;
    ip.display_qty = 200;
    IcebergStrategy ice(parent(1'000), ip);  // Medium: joins the bid
    Pipeline p(ice, limits_for(1'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 1'000);
    p.on_tick(tick(1, k0930, 99'995, 100'005));
    CHECK(ice.children_sent() == 1 && p.oms().open_orders() == 1);
    p.on_tick(tick(2, k0930 + 60, 99'985, 99'990));  // ask 99,990 < our 99,995: 60 shares through
    const Order* o = p.oms().find(ice.child());
    CHECK(o && o->cum_qty == 60 && o->status == OrderStatus::PartiallyFilled);
    p.on_tick(tick(3, k0930 + 120, 99'985, 99'990));
    CHECK(ice.children_sent() == 1);  // still the same child: no top-up on a partial fill
    for (SeqNum s = 4; s < 10; ++s) p.on_tick(tick(s, k0930 + 60 * static_cast<std::int64_t>(s), 99'985, 99'990));
    CHECK(ice.children_sent() >= 2);  // after the first child was used up, the next one
    CHECK(p.oms().stats().anomalies == 0);
}

void test_iceberg_amend_and_cancel() {
    MatchingEngine e(depth(1, 60));
    IcebergParams ip;
    ip.display_qty = 200;
    IcebergStrategy ice(parent(1'000), ip);
    Pipeline p(ice, limits_for(1'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 1'000);
    p.on_tick(tick(1, k0930, 99'995, 100'005));
    p.on_tick(tick(2, k0930 + 60, 99'985, 99'990));  // child has 60 of 200
    ice.amend(150, 0);                                // parent cut to 150: child may total 150
    p.on_tick(tick(3, k0930 + 120, 99'995, 100'005));
    const Order* o = p.oms().find(ice.child());
    CHECK(o && o->qty == 150);
    ice.amend(50, 0);                                 // already 60 filled: the child goes
    p.on_tick(tick(4, k0930 + 180, 99'995, 100'005));
    p.on_tick(tick(5, k0930 + 240, 99'995, 100'005));
    CHECK(p.oms().open_orders() == 0 && ice.child() == 0);
    CHECK(p.oms().stats().bought_qty == 60);          // no new child: the parent is done
    // cancel_all on a fresh parent
    MatchingEngine e2(depth(1, 60));
    IcebergStrategy ice2(parent(1'000), ip);
    Pipeline p2(ice2, limits_for(1'000), std::make_unique<BookGateway>(e2));
    p2.set_parent(Side::Buy, 1'000);
    p2.on_tick(tick(1, k0930, 99'995, 100'005));
    ice2.cancel_all();
    p2.on_tick(tick(2, k0930 + 60, 99'995, 100'005));
    p2.on_tick(tick(3, k0930 + 120, 99'995, 100'005));
    CHECK(p2.oms().open_orders() == 0 && ice2.children_sent() == 1);
    // the window end cancels the child
    MatchingEngine e3(depth(1, 60));
    ParentOrder short_window = parent(1'000);
    short_window.end_sec = k0930 + 120;
    IcebergStrategy ice3(short_window, ip);
    Pipeline p3(ice3, limits_for(1'000), std::make_unique<BookGateway>(e3));
    p3.set_parent(Side::Buy, 1'000);
    for (SeqNum s = 1; s <= 4; ++s) p3.on_tick(tick(s, k0930 + 60 * static_cast<std::int64_t>(s - 1), 99'995, 100'005));
    CHECK(p3.oms().open_orders() == 0 && ice3.children_sent() == 1);
    CHECK_THROWS(IcebergStrategy(parent(1'000, 100), IcebergParams{200, 0}));  // display above max child
}

// ------------------------------------------------------------------ passive

std::vector<ScheduleStep> flat(Qty qty, std::int32_t start, std::int32_t end, std::int32_t slice) {
    return build_schedule(qty, start, slice, std::vector<Qty>(bucket_count(start, end, slice), 1));
}

// A resting buy at the bid; the next tick's ask comes down to exactly that price.
Qty touch_then_through(PassiveFill rule, Qty* after_through) {
    MatchingEngine e(depth(1, 1'000, rule));
    PassiveParams pp;
    pp.reprice_ticks = 0;
    PassiveStrategy ps(parent(1'000, 500, Urgency::Low), pp, flat(1'000, k0930, k1500, 1'800));  // first step 90 < tolerance 100
    Pipeline p(ps, limits_for(1'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 1'000);
    p.on_tick(tick(1, k0930, 99'995, 100'005));       // rests a buy at 99,995
    CHECK(ps.passive_sent() == 1 && p.oms().stats().bought_qty == 0);
    p.on_tick(tick(2, k0930 + 60, 99'990, 99'995));   // the ask touches 99,995
    const Qty at_touch = p.oms().stats().bought_qty;
    p.on_tick(tick(3, k0930 + 120, 99'985, 99'990));  // trades through it
    *after_through = p.oms().stats().bought_qty;
    CHECK(p.oms().stats().anomalies == 0);
    return at_touch;
}

void test_touching_the_price_is_not_a_fill_under_through() {
    Qty through_at = 0, at_at = 0;
    CHECK(touch_then_through(PassiveFill::AtPrice, &at_at) > 0);    // optimistic rule: touch fills
    CHECK(touch_then_through(PassiveFill::Through, &through_at) == 0);  // conservative: it does not
    CHECK(through_at > 0);                                           // ... until traded through
}

void test_passive_reprices_crosses_when_behind_and_completes() {
    MatchingEngine e(depth(5, 1'000, PassiveFill::Through));
    PassiveParams pp;
    pp.reprice_ticks = 2;
    PassiveStrategy ps(parent(2'000, 500, Urgency::Medium), pp, flat(2'000, k0930, k1500, 1'800));
    Pipeline p(ps, limits_for(2'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 2'000);
    std::vector<Tick> ticks;
    // Price rises 1 paisa-tick every minute: a passive buy is never traded through, so it is
    // re-priced, falls behind, and has to take liquidity to keep up.
    for (std::int64_t m = 0; m < 375; ++m) {
        const Price mid = 100'000 + 5 * m;
        ticks.push_back(tick(static_cast<SeqNum>(m + 1), 9 * 3600 + 15 * 60 + m * 60, mid - 5, mid + 5, 1'000));
    }
    const Run r = feed(p, ticks, 2'000);
    CHECK(!r.over_parent);
    CHECK(ps.reprices() > 0);
    CHECK(ps.crossing_sent() > 0);
    CHECK(p.oms().stats().bought_qty == 2'000);  // Medium urgency takes the rest in the final window
    CHECK(p.oms().open_orders() == 0);           // nothing left resting after the window
    CHECK(p.oms().stats().anomalies == 0);
    std::string why;
    CHECK(p.oms().check_invariants(&why));
}

void test_passive_low_urgency_may_end_unfilled() {
    MatchingEngine e(depth(5, 1'000, PassiveFill::Through));
    PassiveParams pp;
    PassiveStrategy ps(parent(2'000, 500, Urgency::Low), pp, flat(2'000, k0930, k1500, 1'800));
    Pipeline p(ps, limits_for(2'000), std::make_unique<BookGateway>(e));
    p.set_parent(Side::Buy, 2'000);
    feed(p, day_of_minutes(1'000), 2'000);  // flat market: nothing ever trades through
    const Qty got = p.oms().stats().bought_qty;
    CHECK(got < 2'000 && got >= 2'000 - ps.tolerance() - 500);  // kept within tolerance by crossing
    CHECK(p.oms().open_orders() == 0);
}

// ------------------------------------------------------------------ VWAP profile

void test_vwap_profiles() {
    // Three days, two 1-hour buckets 10:00-12:00. Day 3 has a freak second bucket.
    auto day = [](int d, std::uint32_t a, std::uint32_t b) {
        return std::vector<Tick>{tick(1, 10 * 3600, 99'995, 100'005, a, d), tick(2, 11 * 3600, 99'995, 100'005, b, d)};
    };
    const std::vector<std::vector<Tick>> h = {day(0, 300, 100), day(1, 300, 100), day(2, 100, 900)};
    ProfileParams sum;
    sum.lookback = 0;
    const auto ws = vwap_weights(h, 10 * 3600, 12 * 3600, 3'600, sum);
    CHECK(ws.size() == 2 && ws[0] == 700 && ws[1] == 1'100);  // raw totals: the freak day dominates
    ProfileParams med = sum;
    med.method = ProfileMethod::Median;
    const auto wm = vwap_weights(h, 10 * 3600, 12 * 3600, 3'600, med);
    CHECK(wm[0] == 750'000 && wm[1] == 250'000);              // median shares ignore it
    ProfileParams cap = sum;
    cap.method = ProfileMethod::Capped;
    cap.cap_pct = 200;
    const auto wc = vwap_weights(h, 10 * 3600, 12 * 3600, 3'600, cap);
    CHECK(wc[1] == (250'000 + 250'000 + 500'000) / 3);        // the 90% share capped at 2 x 25%
    ProfileParams blend = med;
    blend.blend_pct = 100;
    const auto wb = vwap_weights(h, 10 * 3600, 12 * 3600, 3'600, blend);
    CHECK(wb[0] == wb[1]);                                    // 100% TWAP
    ProfileParams last1 = sum;
    last1.lookback = 1;
    CHECK(vwap_weights(h, 10 * 3600, 12 * 3600, 3'600, last1)[1] == 900);
    CHECK(vwap_weights({}, 10 * 3600, 12 * 3600, 3'600, sum) == std::vector<Qty>({0, 0}));
}

// ------------------------------------------------------------------ look-ahead

// Day 2 is replayed twice: once as is, once with everything after 12:00 changed (prices and
// volumes). Every fill before 12:00 must be identical: nothing decided before 12:00 may depend
// on what happens after it.
std::vector<Fill> fills_before(Algo algo, bool alter_future, std::int32_t cutoff) {
    MatchingEngine engine(depth(5, 300, PassiveFill::Through));
    AlgoConfig c;
    c.qty = 3'000;
    c.max_child = 300;
    c.lookback = 0;
    c.pov.rate_bps = 20;
    AlgoSession s(c, {algo}, [&] { return std::make_unique<BookGateway>(engine); });
    std::vector<Tick> all = day_of_minutes(4'000, 100'000, 0, 1);
    std::vector<Tick> d2;
    for (std::int64_t m = 0; m < 375; ++m) {  // a wavy second day
        const Price mid = 100'000 + 5 * ((m * 7) % 23) - 50;
        d2.push_back(tick(static_cast<SeqNum>(1'000 + m), 9 * 3600 + 15 * 60 + m * 60, mid - 5, mid + 5,
                          static_cast<std::uint32_t>(2'000 + (m % 11) * 500), 1));
    }
    if (alter_future) {
        for (Tick& t : d2) {
            if (ist_seconds_of_day(t.ts_ns) >= cutoff) {
                t.bid += 500;
                t.ask += 500;
                t.last += 500;
                t.volume *= 3;
            }
        }
    }
    all.insert(all.end(), d2.begin(), d2.end());
    for (const Tick& t : all) s.on_tick(t);
    s.finish();
    std::vector<Fill> out;
    for (const Fill& f : s.results(0).back().fills) {
        if (ist_seconds_of_day(f.ts_ns) < cutoff) out.push_back(f);
    }
    return out;
}

void test_no_look_ahead() {
    const std::int32_t cutoff = 12 * 3600;
    for (Algo a : {Algo::Twap, Algo::Vwap, Algo::Pov, Algo::Iceberg, Algo::Passive}) {
        const std::vector<Fill> a1 = fills_before(a, false, cutoff), a2 = fills_before(a, true, cutoff);
        CHECK(!a1.empty());
        bool same = a1.size() == a2.size();
        for (std::size_t i = 0; same && i < a1.size(); ++i) {
            same = a1[i].ts_ns == a2[i].ts_ns && a1[i].qty == a2[i].qty && a1[i].px == a2[i].px &&
                   a1[i].order_id == a2[i].order_id;
        }
        if (!same) std::printf("look-ahead: %s decisions before 12:00 changed with the afternoon\n", algo_name(a));
        CHECK(same);
    }
}

void test_bar_stamp_close() {
    const std::vector<Bar> bars = {Bar{1'000, 100, 100, 100, 100, 7}};
    CHECK(bars_to_ticks(bars, 5)[0].ts_ns == 1'000);
    CHECK(bars_to_ticks(bars, 5, BarStamp::Close)[0].ts_ns == 1'000 + kBarNs);
    CHECK_THROWS(parse_bar_stamp("middle"));
}

void test_threaded_mode_refuses_phase7_algos() {
    ThreadingConfig tc;
    CHECK_THROWS(ThreadedSession(AlgoConfig{}, {Algo::Pov}, {}, false, tc));
    CHECK_THROWS(parse_algo("vwop"));
    CHECK(parse_algo("passive") == Algo::Passive);
}

}  // namespace

int main() {
    test_pov_target_arithmetic();
    test_pov_follows_external_volume_only();
    test_pov_parent_limit();
    test_pov_deadline_by_urgency();
    test_iceberg_one_child_at_a_time_and_replenishes();
    test_iceberg_partial_fill_does_not_replenish();
    test_iceberg_amend_and_cancel();
    test_touching_the_price_is_not_a_fill_under_through();
    test_passive_reprices_crosses_when_behind_and_completes();
    test_passive_low_urgency_may_end_unfilled();
    test_vwap_profiles();
    test_no_look_ahead();
    test_bar_stamp_close();
    test_threaded_mode_refuses_phase7_algos();
    return check_summary("exec_algos");
}
