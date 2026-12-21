// ThreadedSession (upgrade Phase 5): the five-thread pipeline must reproduce the
// single-threaded AlgoSession, survive tiny queues under every wait policy, and shut down
// cleanly (an error on any thread reaches the caller and every thread exits).

#include "check.h"
#include "matching_engine.h"
#include "session.h"
#include "thread_gateway.h"
#include "threaded_session.h"
#include "time_util.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <vector>

namespace {

using namespace oms;

constexpr std::int64_t kMidnightIst20261210 = 1'796'841'000;

// One tick per minute 09:15-15:29 per day, volume heavier in the morning.
std::vector<Tick> synthetic_days(int days) {
    std::vector<Tick> ticks;
    SeqNum seq = 1;
    for (int d = 0; d < days; ++d) {
        for (std::int32_t s = 9 * 3600 + 15 * 60; s < 15 * 3600 + 30 * 60; s += 60) {
            const Price last = 100'000 + 5 * static_cast<Price>((seq * 7) % 50);
            const std::uint32_t vol = s < 12 * 3600 ? 3'000 : 1'000;
            const TimestampNs ts = (kMidnightIst20261210 + d * kSecPerDay + s) * kNsPerSec;
            ticks.push_back(Tick{seq++, ts, last - 5, last + 5, last, vol});
        }
    }
    return ticks;
}

AlgoConfig config() {
    AlgoConfig c;
    c.qty = 4'000;
    c.start_sec = 9 * 3600 + 30 * 60;
    c.end_sec = 15 * 3600;
    c.slice_sec = 10 * 60;
    c.max_child = 300;  // several children per slice: lots of orders through the rings
    return c;
}

const std::vector<Algo> kAlgos{Algo::Twap, Algo::Vwap};

using Results = std::vector<std::vector<DayResult>>;

Results run_st(const std::vector<Tick>& ticks, bool book) {
    std::unique_ptr<MatchingEngine> engine;
    GatewayFactory f;
    if (book) {
        engine = std::make_unique<MatchingEngine>(BookConfig{});
        MatchingEngine* e = engine.get();
        f = [e] { return std::make_unique<BookGateway>(*e); };
    }
    AlgoSession s(config(), kAlgos, f);
    for (const Tick& t : ticks) s.on_tick(t);
    s.finish();
    return s.all_results();
}

struct MtRun {
    Results                  results;
    std::vector<QueueReport> queues;
    std::uint64_t            ticks = 0;
};

MtRun run_mt(const std::vector<Tick>& ticks, bool book, ThreadingConfig tc, std::int64_t pace_tps = 0) {
    std::unique_ptr<MatchingEngine> engine;
    GatewayFactory f;
    if (book) {
        engine = std::make_unique<MatchingEngine>(BookConfig{});
        MatchingEngine* e = engine.get();
        f = [e] { return std::make_unique<BookGateway>(*e); };
    }
    ThreadedSession s(config(), kAlgos, f, /*remote_orders=*/false, tc);
    s.run_file(ticks, pace_tps);
    return MtRun{s.all_results(), s.queues(), s.ticks()};
}

bool same_fills(const std::vector<Fill>& a, const std::vector<Fill>& b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (a[i].order_id != b[i].order_id || a[i].qty != b[i].qty || a[i].px != b[i].px ||
            a[i].ts_ns != b[i].ts_ns || a[i].side != b[i].side) {
            return false;
        }
    }
    return true;
}

// Everything an output file is built from, day by day.
bool same_results(const Results& a, const Results& b) {
    if (a.size() != b.size()) return false;
    for (std::size_t k = 0; k < a.size(); ++k) {
        if (a[k].size() != b[k].size()) return false;
        for (std::size_t d = 0; d < a[k].size(); ++d) {
            const DayResult& x = a[k][d];
            const DayResult& y = b[k][d];
            if (x.date != y.date || x.skipped != y.skipped || x.filled != y.filled || x.orders != y.orders ||
                x.avg_px != y.avg_px || x.risk_rejects != y.risk_rejects || x.anomalies != y.anomalies ||
                x.late_fills != y.late_fills || x.unsettled != y.unsettled || x.cancels != y.cancels ||
                x.cancelled_qty != y.cancelled_qty || !same_fills(x.fills, y.fills)) {
                std::fprintf(stderr,
                             "  differs: algo %zu day %d: filled %lld/%lld orders %llu/%llu avg %lld/%lld "
                             "risk_rejects %llu/%llu anomalies %llu/%llu late %llu/%llu unsettled %llu/%llu "
                             "cancels %llu/%llu fills %zu/%zu\n",
                             k, static_cast<int>(x.date), static_cast<long long>(x.filled), static_cast<long long>(y.filled),
                             static_cast<unsigned long long>(x.orders), static_cast<unsigned long long>(y.orders),
                             static_cast<long long>(x.avg_px), static_cast<long long>(y.avg_px),
                             static_cast<unsigned long long>(x.risk_rejects), static_cast<unsigned long long>(y.risk_rejects),
                             static_cast<unsigned long long>(x.anomalies), static_cast<unsigned long long>(y.anomalies),
                             static_cast<unsigned long long>(x.late_fills), static_cast<unsigned long long>(y.late_fills),
                             static_cast<unsigned long long>(x.unsettled), static_cast<unsigned long long>(y.unsettled),
                             static_cast<unsigned long long>(x.cancels), static_cast<unsigned long long>(y.cancels),
                             x.fills.size(), y.fills.size());
                return false;
            }
        }
    }
    return true;
}

Qty total_filled(const Results& r) {
    Qty q = 0;
    for (const auto& days : r) {
        for (const DayResult& d : days) q += d.filled;
    }
    return q;
}

ThreadingConfig tc_of(WaitPolicy w, std::size_t cap, bool lockstep) {
    ThreadingConfig tc;
    tc.wait = w;
    tc.queue_capacity = cap;
    tc.lockstep = lockstep;
    return tc;
}

const WaitPolicy kPolicies[] = {WaitPolicy::Spin, WaitPolicy::Yield, WaitPolicy::Block};

// --lockstep reproduces the single-threaded run exactly, in both fill models.
void test_lockstep_matches_single_threaded() {
    const std::vector<Tick> ticks = synthetic_days(4);
    for (const bool book : {false, true}) {
        const Results st = run_st(ticks, book);
        CHECK(total_filled(st) > 0);
        for (const WaitPolicy w : kPolicies) {
            const MtRun mt = run_mt(ticks, book, tc_of(w, 1'024, true));
            CHECK(same_results(st, mt.results));
            CHECK(mt.ticks == ticks.size());
        }
    }
}

// Touch model: no report changes open quantity without a fill, so even the free-running
// pipeline (strategy ahead of the OMS) makes the same decisions.
void test_free_running_touch_matches_single_threaded() {
    const std::vector<Tick> ticks = synthetic_days(3);
    const Results st = run_st(ticks, false);
    for (const WaitPolicy w : kPolicies) {
        CHECK(same_results(st, run_mt(ticks, false, tc_of(w, 1'024, false)).results));
    }
}

// Capacity-2 rings: every producer meets a full ring over and over. Backpressure waits, it
// never drops, so nothing is lost and the lockstep results are still exact.
void test_saturated_queues_lose_nothing() {
    const std::vector<Tick> ticks = synthetic_days(2);
    for (const bool book : {false, true}) {
        const Results st = run_st(ticks, book);
        for (const WaitPolicy w : kPolicies) {
            const MtRun mt = run_mt(ticks, book, tc_of(w, 2, true));
            CHECK(same_results(st, mt.results));
        }
    }
    // Free running with tiny rings: the rings really do fill, and still every tick arrives.
    const Results st = run_st(ticks, false);
    for (const WaitPolicy w : kPolicies) {
        const MtRun mt = run_mt(ticks, false, tc_of(w, 2, false));
        CHECK(same_results(st, mt.results));
        std::uint64_t full = 0;
        for (const QueueReport& q : mt.queues) {
            CHECK(q.high_water <= q.capacity);
            full += q.full_events;
        }
        CHECK(full > 0);
        CHECK(!mt.queues.empty() && mt.queues[0].pushes >= ticks.size());  // md -> feed carried every tick
    }
}

// Messages keep their order: the fills of every day come back in order-id and time order
// (each pipeline numbers its orders 1, 2, 3 ... and the OMS records fills as they arrive).
void test_reports_arrive_in_order() {
    const MtRun mt = run_mt(synthetic_days(3), true, tc_of(WaitPolicy::Yield, 4, false));
    for (const auto& days : mt.results) {
        for (const DayResult& d : days) {
            for (std::size_t i = 1; i < d.fills.size(); ++i) {
                CHECK(d.fills[i - 1].ts_ns <= d.fills[i].ts_ns);
                CHECK(d.fills[i - 1].order_id <= d.fills[i].order_id);
            }
        }
    }
}

// Paced replay (each tick released at its scheduled time) changes timing, not results.
void test_paced_replay_matches() {
    const std::vector<Tick> ticks = synthetic_days(1);
    const Results st = run_st(ticks, false);
    CHECK(same_results(st, run_mt(ticks, false, tc_of(WaitPolicy::Block, 64, false), 20'000).results));
}

// An exception on the gateway thread (factory) and on the OMS thread (pipeline hook) both
// reach the caller; every other thread unwinds instead of waiting forever.
void test_errors_propagate_and_threads_exit() {
    const std::vector<Tick> ticks = synthetic_days(3);
    for (const WaitPolicy w : kPolicies) {
        auto calls = std::make_shared<std::atomic<int>>(0);
        auto engine = std::make_shared<MatchingEngine>(BookConfig{});  // outlives every gateway (held by the factory)
        GatewayFactory bad = [calls, engine]() -> std::unique_ptr<OrderGateway> {
            if (++*calls > 2) throw std::runtime_error("gateway factory failed");  // day 2
            return std::make_unique<BookGateway>(*engine);
        };
        bool threw = false;
        try {
            ThreadedSession s(config(), kAlgos, bad, false, tc_of(w, 8, false));
            s.run_file(ticks, 0);
        } catch (const std::runtime_error& e) {
            threw = std::string(e.what()) == "gateway factory failed";
        }
        CHECK(threw);

        bool hook_threw = false;
        try {
            ThreadedSession s(config(), kAlgos, {}, false, tc_of(w, 8, false));
            s.set_pipeline_hook([](Pipeline&, std::int32_t date, std::size_t) {
                if (date == 20261211) throw std::logic_error("hook failed");
            });
            s.run_file(ticks, 0);
        } catch (const std::logic_error& e) {
            hook_threw = std::string(e.what()) == "hook failed";
        }
        CHECK(hook_threw);
    }
}

// Runs back to back on the same process: nothing leaks between sessions, stop is clean.
void test_repeated_start_stop() {
    const std::vector<Tick> ticks = synthetic_days(1);
    const Results st = run_st(ticks, true);
    for (int i = 0; i < 20; ++i) {
        const WaitPolicy w = kPolicies[i % 3];
        CHECK(same_results(st, run_mt(ticks, true, tc_of(w, 16, true)).results));
    }
}

// --latency: every stage lands in the thread that owns it (no sample dropped for lack of
// room), and the merged recorder has the whole path.
void test_latency_recording() {
    const std::vector<Tick> ticks = synthetic_days(2);
    for (const bool lockstep : {false, true}) {
        ThreadingConfig tc = tc_of(WaitPolicy::Yield, 64, lockstep);
        tc.latency = true;
        tc.latency_capacity = ticks.size() * 3 + 1'024;
        ThreadedSession s(config(), kAlgos, {}, false, tc);
        s.run_file(ticks, 0);
        const LatencyRecorder* r = s.latency();
        CHECK(r != nullptr);
        if (!r) continue;
        CHECK(r->dropped() == 0);
        CHECK(r->count(Stage::QueueMdToFeed) == ticks.size());
        CHECK(r->count(Stage::FeedHandler) == ticks.size());
        CHECK(r->count(Stage::Strategy) > 0 && r->count(Stage::Risk) > 0);
        CHECK(r->count(Stage::TickToTrade) == r->count(Stage::GatewaySend));
        CHECK(r->count(Stage::TickToTrade) == r->count(Stage::TickToEnqueue));
        CHECK(r->count(Stage::OrderRoundTrip) == r->count(Stage::TickToTrade));
    }
}

// A recorder made for some stages keeps only those; the rest are counted as dropped.
// B20 (found under load, 1 in 11 to 94 in 150 runs): a gateway slot is reused every day and the
// gateway thread can lag a day behind. The day-end settle took "the gateway has done as many
// commands as this pipeline sent" to mean "nothing more can come"; yesterday's count for the
// same slot could equal today's sent count, so today's settle ended at once and its reports
// arrived after the slot was closed (all counted late, every order unsettled). The published
// count now carries its generation: another day's count never matches.
void test_settle_ignores_another_days_done_count() {
    std::atomic<bool> abort{false};
    GatewayLink link(64, WaitPolicy::Spin, abort);
    Doorbell oms_bell;
    link.oms_bell = &oms_bell;
    GatewayPort port(link);
    port.open_slot(0, 2);  // today's pipeline: generation 2 (no gateway thread: nothing is applied)
    QueuedGateway q(port, 0, 2, /*remote=*/false);
    const Tick t{1, 0, 99, 101, 100, 10};
    for (int i = 0; i < 3; ++i) q.on_market_tick(t);  // today: 3 commands sent
    using Clock = std::chrono::steady_clock;

    link.done[0].store(done_word(1, 3), std::memory_order_release);  // yesterday's slot also did 3
    const auto t0 = Clock::now();
    CHECK(!q.wait_for_reports(40));
    CHECK(Clock::now() - t0 >= std::chrono::milliseconds(35));  // waited for today's: not "nothing more"

    link.done[0].store(done_word(2, 3), std::memory_order_release);  // today's 3 are done
    const auto t1 = Clock::now();
    CHECK(!q.wait_for_reports(2'000));
    CHECK(Clock::now() - t1 < std::chrono::milliseconds(1'000));  // nothing more can come: at once
    CHECK(done_word(1, 3) != done_word(2, 3));
}

void test_stage_mask() {
    LatencyRecorder r(4, stage_bit(Stage::Risk));
    r.record(Stage::Risk, 10);
    r.record(Stage::Strategy, 10);
    CHECK(r.count(Stage::Risk) == 1 && r.count(Stage::Strategy) == 0 && r.dropped() == 1);
}

}  // namespace

int main() {
    test_lockstep_matches_single_threaded();
    test_free_running_touch_matches_single_threaded();
    test_saturated_queues_lose_nothing();
    test_reports_arrive_in_order();
    test_paced_replay_matches();
    test_errors_propagate_and_threads_exit();
    test_repeated_start_stop();
    test_latency_recording();
    test_stage_mask();
    test_settle_ignores_another_days_done_count();
    return check_summary("threaded");
}
