#include "check.h"
#include "strategy.h"
#include "time_util.h"

#include <vector>

namespace {

using namespace oms;

constexpr std::int32_t k0930 = 9 * 3600 + 30 * 60;
constexpr std::int32_t k1000 = 10 * 3600;

// A timestamp at the given IST time of day on 2026-12-10.
TimestampNs at(std::int32_t sec_of_day) {
    constexpr std::int64_t kMidnightIst20261210 = 1'796'841'000;  // seconds since epoch
    return (kMidnightIst20261210 + sec_of_day) * kNsPerSec;
}

MarketState market_at(std::int32_t sec_of_day) {
    MarketState m;
    m.valid = true;
    m.ts_ns = at(sec_of_day);
    m.bid = 9'995;
    m.ask = 10'005;
    m.last = 10'000;
    return m;
}

void test_bucket_count() {
    CHECK(bucket_count(k0930, k1000, 300) == 6);
    CHECK(bucket_count(k0930, k1000 + 1, 300) == 7);  // partial last bucket
    CHECK_THROWS(bucket_count(k1000, k0930, 300));
    CHECK_THROWS(bucket_count(k0930, k1000, 0));
}

void test_twap_schedule_splits_evenly() {
    const auto s = build_schedule(1'000, k0930, 300, std::vector<Qty>(6, 1));
    CHECK(s.size() == 6);
    CHECK(s[0].start_sec == k0930 && s[0].cum_qty == 166);
    CHECK(s[1].start_sec == k0930 + 300 && s[1].cum_qty == 333);
    CHECK(s[5].cum_qty == 1'000);  // remainder lands by the end, never lost
}

void test_vwap_schedule_follows_weights() {
    const auto s = build_schedule(1'000, k0930, 300, {50, 0, 30, 20});
    CHECK(s[0].cum_qty == 500);
    CHECK(s[1].cum_qty == 500);  // zero-volume bucket: nothing new to do
    CHECK(s[2].cum_qty == 800);
    CHECK(s[3].cum_qty == 1'000);

    CHECK_THROWS(build_schedule(1'000, k0930, 300, {}));
    CHECK_THROWS(build_schedule(1'000, k0930, 300, {0, 0}));
    CHECK_THROWS(build_schedule(1'000, k0930, 300, {1, -1}));
    CHECK_THROWS(build_schedule(0, k0930, 300, {1}));
}

void test_target_at() {
    ScheduleStrategy st(Side::Buy, build_schedule(600, k0930, 300, std::vector<Qty>(6, 1)), k1000, 1'000);
    CHECK(st.target_at(k0930 - 1) == 0);
    CHECK(st.target_at(k0930) == 100);
    CHECK(st.target_at(k0930 + 299) == 100);
    CHECK(st.target_at(k0930 + 300) == 200);
    CHECK(st.target_at(k1000 - 1) == 600);
    CHECK(st.parent_qty() == 600);
}

void test_catches_up_and_never_overshoots() {
    ScheduleStrategy st(Side::Buy, build_schedule(600, k0930, 300, std::vector<Qty>(6, 1)), k1000, 1'000);
    PositionView p;

    CHECK(!st.on_market(market_at(k0930 - 60), p));  // before the window

    auto i = st.on_market(market_at(k0930), p);
    CHECK(i && i->side == Side::Buy && i->qty == 100 && i->type == OrderType::Market);

    p.open_buy_qty = 100;  // sent, not filled yet: counts as done
    CHECK(!st.on_market(market_at(k0930 + 60), p));

    p.open_buy_qty = 0;    // ...then rejected: catch up again
    i = st.on_market(market_at(k0930 + 120), p);
    CHECK(i && i->qty == 100);

    p.position = 100;      // filled; later, two buckets behind
    p.filled_buy_qty = 100;
    i = st.on_market(market_at(k0930 + 900), p);
    CHECK(i && i->qty == 300);  // target 400 - done 100

    p.position = 600;
    p.filled_buy_qty = 600;
    CHECK(!st.on_market(market_at(k1000 - 60), p));  // complete
    p.position = 0;
    p.filled_buy_qty = 0;
    CHECK(!st.on_market(market_at(k1000), p));       // window over: stop, even if behind
}

void test_max_child_and_sell_side() {
    ScheduleStrategy st(Side::Sell, build_schedule(1'000, k0930, 300, {1}), k1000, 300);
    PositionView p;
    auto i = st.on_market(market_at(k0930), p);
    CHECK(i && i->side == Side::Sell && i->qty == 300);  // capped

    p.position = -300;
    p.filled_sell_qty = 300;
    p.open_sell_qty = 600;
    i = st.on_market(market_at(k0930 + 60), p);
    CHECK(i && i->qty == 100);  // 1000 - (300 sold + 600 open)
}

void test_rejects_bad_schedules() {
    CHECK_THROWS(ScheduleStrategy(Side::Buy, {}, k1000, 10));
    CHECK_THROWS(ScheduleStrategy(Side::Buy, {{k0930, 10}}, k0930, 10));                 // end not after last step
    CHECK_THROWS(ScheduleStrategy(Side::Buy, {{k0930, 10}, {k0930, 20}}, k1000, 10));    // times not increasing
    CHECK_THROWS(ScheduleStrategy(Side::Buy, {{k0930, 20}, {k0930 + 1, 10}}, k1000, 10)); // qty decreasing
    CHECK_THROWS(ScheduleStrategy(Side::Buy, {{k0930, 10}}, k1000, 0));
}

void test_time_util() {
    // First bar in data/RELIANCE_1m.csv: 2026-12-10 09:15:00 IST
    const TimestampNs ts = 1'796'874'300'000'000'000;
    CHECK(ist_date(ts) == 20261210);
    CHECK(ist_seconds_of_day(ts) == 9 * 3600 + 15 * 60);
    CHECK(format_ist(ts) == "2026-12-10 09:15 IST");
    CHECK(ist_date(at(0)) == 20261210 && ist_date(at(86'399)) == 20261210);
    CHECK(ist_date(0) == 19700101);                    // 05:30 IST on 1 Jan 1970
    CHECK(ist_date(951'800'000LL * kNsPerSec) == 20000229);  // leap day
    CHECK(parse_hhmm("09:30") == k0930);
    CHECK(format_hhmm(k0930) == "09:30");
    CHECK_THROWS(parse_hhmm("9:30"));
    CHECK_THROWS(parse_hhmm("24:00"));
    CHECK_THROWS(parse_hhmm("09-30"));
}

}  // namespace

int main() {
    test_bucket_count();
    test_twap_schedule_splits_evenly();
    test_vwap_schedule_follows_weights();
    test_target_at();
    test_catches_up_and_never_overshoots();
    test_max_child_and_sell_side();
    test_rejects_bad_schedules();
    test_time_util();
    return check_summary("strategy");
}
