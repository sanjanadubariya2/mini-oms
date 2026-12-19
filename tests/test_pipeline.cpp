// End-to-end: a TWAP parent order through all five boxes on a synthetic day.

#include "check.h"
#include "pipeline.h"
#include "strategy.h"
#include "time_util.h"

#include <vector>

namespace {

using namespace oms;

constexpr std::int64_t kMidnightIst20261210 = 1'796'841'000;  // seconds since epoch
constexpr std::int32_t k0930 = 9 * 3600 + 30 * 60;
constexpr std::int32_t k1030 = 10 * 3600 + 30 * 60;

// One tick per minute from 09:15 to 15:29, price drifting up 5 paise a minute.
std::vector<Tick> synthetic_day() {
    std::vector<Tick> ticks;
    SeqNum seq = 1;
    for (std::int32_t s = 9 * 3600 + 15 * 60; s < 15 * 3600 + 30 * 60; s += 60) {
        const Price last = 100'000 + 5 * static_cast<Price>(seq);
        ticks.push_back(Tick{seq++, (kMidnightIst20261210 + s) * kNsPerSec, last - 5, last + 5, last, 1'000});
    }
    return ticks;
}

RiskLimits loose_limits(Qty parent) {
    RiskLimits l;
    l.max_order_qty = 1'000;
    l.max_order_notional = 1'000'000'000;
    l.max_long_qty = l.max_short_qty = parent;
    l.max_loss = 1'000'000'000;
    return l;
}

void test_twap_completes_exactly() {
    ScheduleStrategy st(Side::Buy, build_schedule(1'200, k0930, 600, std::vector<Qty>(6, 1)), k1030, 1'000);
    Pipeline p(st, loose_limits(1'200));
    p.run(synthetic_day());

    const OmsStats& s = p.oms().stats();
    CHECK(s.bought_qty == 1'200);
    CHECK(s.orders == 6);  // one child per 10-minute bucket
    CHECK(s.anomalies == 0 && s.rejects == 0);
    CHECK(p.oms().open_orders() == 0);
    CHECK(p.oms().view(0).position == 1'200);
    for (const Fill& f : p.oms().fills()) {
        const std::int32_t t = ist_seconds_of_day(f.ts_ns);
        CHECK(t >= k0930 && t < k1030);  // only inside the window
    }
}

void test_small_child_size_spreads_over_ticks() {
    ScheduleStrategy st(Side::Buy, build_schedule(1'200, k0930, 600, std::vector<Qty>(6, 1)), k1030, 50);
    Pipeline p(st, loose_limits(1'200));
    p.run(synthetic_day());
    CHECK(p.oms().stats().bought_qty == 1'200);
    CHECK(p.oms().stats().orders == 24);  // 200 per bucket in 50-share children
}

void test_risk_limit_caps_the_algo() {
    ScheduleStrategy st(Side::Buy, build_schedule(1'200, k0930, 600, std::vector<Qty>(6, 1)), k1030, 1'000);
    Pipeline p(st, loose_limits(500));  // position limit below the parent size
    p.run(synthetic_day());
    CHECK(p.oms().stats().bought_qty <= 500);
    CHECK(p.risk().count(RiskResult::LongLimit) > 0);
    CHECK(p.oms().stats().anomalies == 0);
}

}  // namespace

int main() {
    test_twap_completes_exactly();
    test_small_child_size_spreads_over_ticks();
    test_risk_limit_caps_the_algo();
    return check_summary("pipeline");
}
