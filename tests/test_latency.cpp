// LatencyRecorder, and the stages a Pipeline records.

#include "check.h"
#include "latency.h"
#include "pipeline.h"
#include "strategy.h"
#include "time_util.h"

#include <vector>

namespace {

using namespace oms;

void test_percentiles() {
    LatencyRecorder r(1'000);
    for (int i = 100; i >= 1; --i) r.record(Stage::Risk, i);  // order doesn't matter
    const LatencySummary s = r.summary(Stage::Risk);
    CHECK(s.count == 100);
    CHECK(s.p50 == 50 && s.p90 == 90 && s.p99 == 99 && s.p999 == 100 && s.max == 100);
    CHECK(s.mean == 50.5);
    CHECK(r.summary(Stage::Send).count == 0);
}

void test_single_sample() {
    LatencyRecorder r(10);
    r.record(Stage::Send, 7);
    const LatencySummary s = r.summary(Stage::Send);
    CHECK(s.p50 == 7 && s.p99 == 7 && s.max == 7);
}

void test_full_recorder_drops_and_counts() {
    LatencyRecorder r(3);
    for (int i = 0; i < 5; ++i) r.record(Stage::Strategy, i);
    CHECK(r.count(Stage::Strategy) == 3);
    CHECK(r.dropped() == 2);
}

void test_clock() {
    const std::int64_t a = mono_ns();
    const std::int64_t b = mono_ns();
    CHECK(b >= a);
    const std::int64_t overhead = LatencyRecorder::clock_overhead_ns();
    CHECK(overhead >= 0 && overhead < 10'000);  // tens of ns normally; generous for slow CI machines
}

// One synthetic day through an in-process pipeline: which stages get samples.
void test_pipeline_records_every_stage() {
    constexpr std::int64_t kMidnight = 1'796'841'000;
    std::vector<Tick> day;
    SeqNum seq = 1;
    for (std::int32_t s = 9 * 3600 + 15 * 60; s < 11 * 3600; s += 60) {
        day.push_back(Tick{seq++, (kMidnight + s) * kNsPerSec, 99'995, 100'005, 100'000, 1'000});
    }
    ScheduleStrategy st(Side::Buy, build_schedule(600, 9 * 3600 + 30 * 60, 600, std::vector<Qty>(6, 1)),
                        10 * 3600 + 30 * 60, 1'000);
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 600;

    LatencyRecorder rec;
    Pipeline p(st, limits);
    p.set_latency_recorder(&rec);
    for (const Tick& t : day) p.on_tick(t, mono_ns());

    const std::size_t orders = p.oms().stats().orders;
    CHECK(orders == 6);
    CHECK(rec.count(Stage::MdToPipeline) == day.size());
    CHECK(rec.count(Stage::FeedHandler) == day.size());
    CHECK(rec.count(Stage::Strategy) == day.size());
    CHECK(rec.count(Stage::Risk) == orders);  // only ticks that produced an intent
    CHECK(rec.count(Stage::Send) == orders);
    CHECK(rec.count(Stage::TickToTrade) == orders);
    CHECK(rec.count(Stage::OrderRoundTrip) == orders);  // in-process: the ACK comes straight back
    // Tick-to-trade contains the send, so it can't be shorter.
    CHECK(rec.summary(Stage::TickToTrade).p50 >= rec.summary(Stage::Send).p50);
}

void test_no_recorder_no_samples() {
    ScheduleStrategy st(Side::Buy, build_schedule(10, 0, 60, {1}), 120, 10);
    Pipeline p(st, RiskLimits{});
    p.on_tick(Tick{1, 0, 99, 101, 100, 1});  // must simply work with no recorder attached
    CHECK(p.feed().applied() == 1);
}

}  // namespace

int main() {
    test_percentiles();
    test_single_sample();
    test_full_recorder_drops_and_counts();
    test_clock();
    test_pipeline_records_every_stage();
    test_no_recorder_no_samples();
    return check_summary("latency");
}
