#include "analytics.h"
#include "check.h"
#include "time_util.h"

#include <cmath>
#include <vector>

namespace {

using namespace oms;

constexpr std::int64_t kMidnightIst20261210 = 1'796'841'000;  // seconds since epoch
constexpr std::int32_t k0930 = 9 * 3600 + 30 * 60;

Tick tick_at(std::int64_t day, std::int32_t sec_of_day, Price last, std::uint32_t vol) {
    const TimestampNs ts = (kMidnightIst20261210 + day * kSecPerDay + sec_of_day) * kNsPerSec;
    return Tick{0, ts, last - 5, last + 5, last, vol};
}

void test_split_by_day() {
    const std::vector<Tick> ticks = {tick_at(0, k0930, 100, 1), tick_at(0, k0930 + 60, 100, 1),
                                     tick_at(1, k0930, 100, 1), tick_at(3, k0930, 100, 1)};
    const auto days = split_by_day(ticks);
    CHECK(days.size() == 3);
    CHECK(days[0].size() == 2 && days[1].size() == 1 && days[2].size() == 1);
    CHECK(ist_date(days[2][0].ts_ns) == 20261213);
    CHECK(split_by_day({}).empty());
}

void test_bucket_volumes() {
    const std::vector<Tick> day = {
        tick_at(0, k0930 - 60, 100, 999),  // before the window: ignored
        tick_at(0, k0930, 100, 10),
        tick_at(0, k0930 + 299, 100, 5),
        tick_at(0, k0930 + 300, 100, 7),
        tick_at(0, k0930 + 900, 100, 999),  // at the end: ignored
    };
    const auto v = bucket_volumes(day, k0930, k0930 + 900, 300);
    CHECK(v.size() == 3);
    CHECK(v[0] == 15 && v[1] == 7 && v[2] == 0);
}

void test_window_benchmark() {
    const std::vector<Tick> day = {
        tick_at(0, k0930 - 60, 50'000, 1'000),  // outside
        tick_at(0, k0930, 10'000, 100),
        tick_at(0, k0930 + 60, 11'000, 300),
    };
    const WindowBenchmark b = window_benchmark(day, k0930, k0930 + 600);
    CHECK(b.has_data);
    CHECK(b.volume == 400);
    CHECK(b.vwap == 10'750);         // (10000*100 + 11000*300) / 400
    CHECK(b.arrival_mid == 10'000);  // mid of the first tick in the window
    CHECK(!window_benchmark(day, 0, 60).has_data);
}

void test_cost_bps() {
    CHECK(std::fabs(cost_bps(Side::Buy, 10'010, 10'000) - 10.0) < 1e-9);    // paid more: cost
    CHECK(std::fabs(cost_bps(Side::Sell, 10'010, 10'000) + 10.0) < 1e-9);   // sold higher: gain
    CHECK(std::fabs(cost_bps(Side::Buy, 9'990, 10'000) + 10.0) < 1e-9);
    CHECK(cost_bps(Side::Buy, 100, 0) == 0.0);
}

}  // namespace

int main() {
    test_split_by_day();
    test_bucket_volumes();
    test_window_benchmark();
    test_cost_bps();
    return check_summary("analytics");
}
