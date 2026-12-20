// Upgrade Phase 8: the configurable simulation models (order latency, impact, touch-fill
// probability, spread) and the walk-forward POV calibration and execution logs.
#include "check.h"
#include "csv_loader.h"
#include "delayed_gateway.h"
#include "exec_algos.h"
#include "matching_engine.h"
#include "pipeline.h"
#include "session.h"
#include "strategy.h"
#include "time_util.h"

#include <cstdint>
#include <memory>
#include <vector>

using namespace oms;

namespace {

constexpr std::int64_t kMidnight = 1'796'841'000;  // 2026-12-10 00:00 IST
constexpr std::int32_t k0930 = 9 * 3600 + 30 * 60;

Tick tick(SeqNum seq, std::int64_t sec_of_day, Price bid, Price ask, std::uint32_t volume = 0, int day = 0) {
    const std::int64_t s = kMidnight + day * 86'400 + sec_of_day;
    return Tick{seq, s * kNsPerSec, bid, ask, (bid + ask) / 2, volume};
}

BookConfig deep(PassiveFill rule = PassiveFill::AtPrice) {
    BookConfig c;
    c.depth_levels = 5;
    c.depth_bps = 0;
    c.depth_min_qty = 10'000;
    c.capacity = 4'096;
    c.arena_bytes = 1u << 20;
    c.passive_fill = rule;
    return c;
}

RiskLimits loose() {
    RiskLimits l;
    l.max_long_qty = l.max_short_qty = 1'000'000;
    l.max_parent_qty = 1'000'000;
    l.collar_bps = 100'000;
    l.max_loss = 1'000'000'000 * kPaisePerRupee;  // the capped-impact test marks big paper losses
    return l;
}

// ---- order latency ---------------------------------------------------------------------------

void test_delayed_orders_meet_a_later_tick() {
    for (std::uint32_t delay : {0u, 2u}) {
        MatchingEngine e(deep());
        PeriodicStrategy st(Side::Buy, 1, 10);  // a 10-share market buy on every tick
        Pipeline p(st, loose(), std::make_unique<DelayedGateway>(std::make_unique<BookGateway>(e), delay));
        for (SeqNum k = 1; k <= 6; ++k) {  // the ask rises 10 paise a tick
            const Price ask = 100'005 + 10 * static_cast<Price>(k);
            p.on_tick(tick(k, k0930 + 60 * static_cast<std::int64_t>(k), ask - 10, ask));
        }
        const std::vector<Fill>& f = p.oms().fills();
        CHECK(!f.empty());
        // The first order was decided on tick 1; it trades at tick 1 + delay's ask.
        CHECK(f.front().px == 100'005 + 10 * static_cast<Price>(1 + delay));
        CHECK(f.size() == 6 - delay);                       // the last `delay` orders are still on their way
        CHECK(p.oms().open_orders() == delay);
        CHECK(p.oms().stats().anomalies == 0);
    }
}

// ---- synthetic impact ------------------------------------------------------------------------

std::vector<Price> impacted_fills(std::int64_t bps, int days = 1, Side side = Side::Buy) {
    BookConfig c = deep();
    c.impact_bps_per_pct = bps;
    c.impact_decay_pct = 50;
    MatchingEngine e(c);
    PeriodicStrategy st(side, 1, 100);  // 100 shares a tick = 1% of each bar's 10,000
    Pipeline p(st, loose(), std::make_unique<BookGateway>(e));
    SeqNum seq = 1;
    for (int d = 0; d < days; ++d) {
        for (int k = 0; k < 8; ++k) p.on_tick(tick(seq++, k0930 + 60 * k, 99'995, 100'005, 10'000, d));
    }
    std::vector<Price> px;
    for (const Fill& f : p.oms().fills()) px.push_back(f.px);
    return px;
}

void test_impact_moves_the_book_and_decays() {
    const std::vector<Price> none = impacted_fills(0);
    for (Price x : none) CHECK(x == 100'005);  // off: every buy at the historical ask
    // 10 bps per 1% at Rs 1,000 = 100 paise per tick of flow; with 50% decay it settles at 200.
    const std::vector<Price> imp = impacted_fills(10);
    CHECK(imp.front() == 100'005);              // the first buy has no earlier flow
    CHECK(imp[1] == 100'105);
    for (std::size_t i = 1; i < imp.size(); ++i) CHECK(imp[i] >= imp[i - 1] && imp[i] <= 100'205);
    CHECK(imp.back() > 100'150);
    // A new day starts unimpacted.
    const std::vector<Price> two = impacted_fills(10, 2);
    CHECK(two.size() == 16 && two[8] == 100'005);
}

// The largest setting (10,000 bps per 1%) asks for a 100% move: the shift stops at 50% of the
// price, both ways, so no quote reaches zero (and the 128-bit intermediate cannot overflow).
void test_impact_is_capped() {
    const std::vector<Price> up = impacted_fills(10'000);
    CHECK(up.size() == 8 && up.front() == 100'005);
    for (std::size_t i = 1; i < up.size(); ++i) CHECK(up[i] == 100'005 + 50'000);
    const std::vector<Price> down = impacted_fills(10'000, 1, Side::Sell);
    CHECK(down.size() == 8 && down.front() == 99'995);
    for (std::size_t i = 1; i < down.size(); ++i) CHECK(down[i] == 99'995 - 50'000);
}

// ---- touch-fill probability ------------------------------------------------------------------

// A resting buy at 99,995; on every other tick the ask comes down to exactly 99,995.
std::uint64_t touch_fills(std::int64_t pct, MatchingEngine** out = nullptr) {
    static std::unique_ptr<MatchingEngine> keep;
    BookConfig c = deep(PassiveFill::Through);
    c.depth_min_qty = 1;  // each touch fills 1 share: the 1,000-share child lasts the whole test
    c.touch_fill_pct = pct;
    keep = std::make_unique<MatchingEngine>(c);
    ParentOrder po;
    po.qty = 1'000'000;
    po.max_child = 1'000;
    po.urgency = Urgency::Low;
    po.end_sec = 15 * 3600;
    PassiveParams pp;
    pp.reprice_ticks = 0;
    pp.catchup_sec = 0;
    // A schedule that never makes it cross: one step at the very end.
    PassiveStrategy ps(po, pp, {ScheduleStep{k0930, 0}, ScheduleStep{15 * 3600 - 60, 1'000'000}});
    Pipeline p(ps, loose(), std::make_unique<BookGateway>(*keep));
    for (SeqNum k = 1; k <= 400; ++k) {
        const bool touch = k % 2 == 0;
        p.on_tick(tick(k, k0930 + static_cast<std::int64_t>(k), touch ? 99'990 : 99'995, touch ? 99'995 : 100'005));
    }
    if (out) *out = keep.get();
    return p.oms().fills().size();
}

void test_touch_fill_probability() {
    CHECK(touch_fills(0) == 0);        // through: touching never fills
    CHECK(touch_fills(100) >= 190);    // at: every touch fills
    MatchingEngine* e = nullptr;
    const std::uint64_t half = touch_fills(50, &e);
    CHECK(half > 60 && half < 140);    // about half of the 200 touches
    CHECK(e->stats().touch_fills_allowed > 0);  // read before the next call replaces the engine
    CHECK(touch_fills(50) == half);    // deterministic
}

// ---- spread model ----------------------------------------------------------------------------

void test_spread_models() {
    const std::vector<Bar> bars = {Bar{1, 100'000, 100'100, 99'900, 100'000, 10}};  // range 200 paise
    SpreadModel constant;
    CHECK(bars_to_ticks(bars, constant, BarStamp::Open)[0].ask == bars_to_ticks(bars, 5)[0].ask);
    SpreadModel wide;
    wide.half_spread = 10;
    CHECK(bars_to_ticks(bars, wide, BarStamp::Open)[0].bid == 99'990);
    SpreadModel range;
    range.range_pct = 25;  // 25% of half the range (100) = 25 paise, already on the 5-paise grid
    const Tick t = bars_to_ticks(bars, range, BarStamp::Open)[0];
    CHECK(t.bid == 99'975 && t.ask == 100'025);
    range.range_pct = 1;   // 1 paisa: rounded up to a tick, but never below the 5-paise floor
    CHECK(bars_to_ticks(bars, range, BarStamp::Open)[0].ask == 100'005);
}

// ---- walk-forward POV calibration and the logs -------------------------------------------------

std::vector<Tick> day(std::uint32_t vol, int d, SeqNum seq0) {
    std::vector<Tick> v;
    for (std::int64_t m = 0; m < 375; ++m) {
        v.push_back(tick(seq0 + static_cast<SeqNum>(m), 9 * 3600 + 15 * 60 + m * 60, 99'995, 100'005, vol, d));
    }
    return v;
}

AlgoSession run_days(const std::vector<std::uint32_t>& vols, std::vector<Algo> algos) {
    AlgoConfig c;
    c.qty = 3'000;
    c.max_child = 300;
    c.lookback = 0;
    c.pov.rate_bps = 0;  // calibrate
    AlgoSession s(c, std::move(algos));
    SeqNum seq = 1;
    for (std::size_t d = 0; d < vols.size(); ++d) {
        for (const Tick& t : day(vols[d], static_cast<int>(d), seq)) s.on_tick(t);
        seq += 375;
    }
    s.finish();
    return s;
}

void test_pov_rate_calibrated_from_earlier_days_only() {
    AlgoSession s = run_days({4'000, 2'000, 9'999}, {Algo::Pov, Algo::Twap});
    const std::vector<DayResult>& r = s.results(0);
    CHECK(r[0].skipped == "no earlier days to calibrate the POV rate from");
    // Window 09:30-15:00 = 330 bars. Day 2: median of {1,320,000} -> 3,000e4 / 1,323,000 = 22.7 -> 23.
    CHECK(r[1].pov_rate_bps == 23);
    // Day 3: median of {1,320,000, 660,000} = 990,000 -> 3,000e4 / 993,000 = 30.2 -> 31.
    CHECK(r[2].pov_rate_bps == 31);
    // Day 3's own (much higher) volume did not enter its rate: same rate when day 3 changes.
    AlgoSession s2 = run_days({4'000, 2'000, 100}, {Algo::Pov});
    CHECK(s2.results(0)[2].pov_rate_bps == 31);
    // Logs: every order recorded; TWAP's schedule recorded and ending at the parent.
    const DayResult& tw = s.results(1)[1];
    CHECK(tw.order_log.size() == tw.orders && !tw.schedule.empty());
    CHECK(tw.schedule.back().cum_qty == 3'000);
    Qty cum = 0;
    for (const Order& o : tw.order_log) cum += o.cum_qty;
    CHECK(cum == tw.filled);
}

}  // namespace

int main() {
    test_delayed_orders_meet_a_later_tick();
    test_impact_moves_the_book_and_decays();
    test_impact_is_capped();
    test_touch_fill_probability();
    test_spread_models();
    test_pov_rate_calibrated_from_earlier_days_only();
    return check_summary("tca_models");
}
