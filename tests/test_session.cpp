// AlgoSession: per-day pipelines driven by a tick stream.

#include "check.h"
#include "session.h"
#include "time_util.h"

#include <vector>

namespace {

using namespace oms;

constexpr std::int64_t kMidnightIst20261210 = 1'796'841'000;  // seconds since epoch

// One tick per minute 09:15-15:29 for each of `days` consecutive days.
std::vector<Tick> synthetic_days(int days) {
    std::vector<Tick> ticks;
    SeqNum seq = 1;
    for (int d = 0; d < days; ++d) {
        for (std::int32_t s = 9 * 3600 + 15 * 60; s < 15 * 3600 + 30 * 60; s += 60) {
            const Price last = 100'000 + 5 * static_cast<Price>(seq % 50);
            // Volume heavier in the morning, so VWAP and TWAP schedules differ.
            const std::uint32_t vol = s < 12 * 3600 ? 3'000 : 1'000;
            const TimestampNs ts = (kMidnightIst20261210 + d * kSecPerDay + s) * kNsPerSec;
            ticks.push_back(Tick{seq++, ts, last - 5, last + 5, last, vol});
        }
    }
    return ticks;
}

AlgoConfig config() {
    AlgoConfig c;
    c.qty = 1'000;
    c.start_sec = 9 * 3600 + 30 * 60;
    c.end_sec = 15 * 3600;
    c.slice_sec = 30 * 60;
    c.max_child = 1'000;
    return c;
}

void test_one_result_per_algo_per_day() {
    AlgoSession s(config(), {Algo::Twap, Algo::Vwap});
    for (const Tick& t : synthetic_days(3)) s.on_tick(t);
    s.finish();

    CHECK(s.days() == 3);
    CHECK(s.results(0).size() == 3 && s.results(1).size() == 3);

    for (const DayResult& r : s.results(0)) {  // TWAP runs every day
        CHECK(r.skipped.empty());
        CHECK(r.filled == 1'000 && r.anomalies == 0 && r.risk_rejects == 0);
        CHECK(r.bench.has_data);
    }
    CHECK(!s.results(1)[0].skipped.empty());  // VWAP: no history on day 1
    CHECK(s.results(1)[1].filled == 1'000 && s.results(1)[2].filled == 1'000);
    CHECK(s.results(0)[1].date == 20261211);
}

void test_vwap_front_loads_when_mornings_are_busy() {
    AlgoSession s(config(), {Algo::Twap, Algo::Vwap});
    for (const Tick& t : synthetic_days(2)) s.on_tick(t);
    s.finish();

    // Qty filled before noon on day 2.
    const auto morning_qty = [](const DayResult& r) {
        Qty q = 0;
        for (const Fill& f : r.fills) {
            if (ist_seconds_of_day(f.ts_ns) < 12 * 3600) q += f.qty;
        }
        return q;
    };
    CHECK(morning_qty(s.results(1)[1]) > morning_qty(s.results(0)[1]));
}

void test_day_without_window_ticks_is_skipped() {
    AlgoConfig c = config();
    c.start_sec = 16 * 3600;  // after the close: no ticks in the window
    c.end_sec = 17 * 3600;
    AlgoSession s(c, {Algo::Twap});
    for (const Tick& t : synthetic_days(1)) s.on_tick(t);
    s.finish();
    CHECK(s.results(0).size() == 1);
    CHECK(s.results(0)[0].skipped == "no ticks in the window");
}

}  // namespace

int main() {
    test_one_result_per_algo_per_day();
    test_vwap_front_loads_when_mornings_are_busy();
    test_day_without_window_ticks_is_skipped();
    return check_summary("session");
}
