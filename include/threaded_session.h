#pragma once
// Multithreaded TWAP/VWAP runner (upgrade Phase 5): the same work as AlgoSession, split over
// five threads that each own their state and talk only through bounded SPSC rings.
//
//   [md]  receive    UDP sockets -> decoded packets        (file mode: replays the CSV, paced)
//     | ring 1
//   [feed] arbitrate A/B arbitration + recovery (MdSequencer), FeedHandler, day boundaries,
//     |              the day's strategies built from history
//     | ring 2
//   [strategy]       TWAP / VWAP decisions on the feed's MarketState and a position view
//     | ring 3                     ^ seqlock per pipeline: the OMS's latest view (never blocks)
//   [oms]  risk + OMS: the only writer of risk and OMS state (Pipeline::on_decided)
//     | ring 4 (commands)   ^ ring 5 (reports, link changes)
//   [gateway]        the real gateways: in-process simulator / book, or TCP sessions
//
// Every message travels in order with the data around it, including control messages (day
// start / end, stop), so a day boundary needs no global pause: each thread handles it when it
// gets to it. Shutdown is the Stop message following the last tick, so every queue is drained
// first; an error on any thread instead sets an abort flag that every loop and every wait
// checks.
//
// Determinism. The simulator sees ticks and orders in exactly the single-threaded order (one
// OMS thread emits them into one ring). The strategy's position view lags the OMS, so the
// strategy adds the intents it sent that the OMS has not processed yet (exact for TWAP/VWAP,
// which only use filled + open). What can still differ in free-running mode: reports that
// change open quantity without a fill (an IOC remainder cancelled by the book) reach the
// strategy a tick or more late, and risk sees fills later. --lockstep removes the lag (the
// feed waits for the OMS to finish each tick, reports included) and reproduces the
// single-threaded results exactly. It is a correctness mode, not a fast one.
#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "latency.h"
#include "md_receiver.h"
#include "session.h"
#include "threading.h"

namespace oms {

struct ThreadingConfig {
    WaitPolicy       wait = WaitPolicy::Yield;
    std::vector<int> cpus;                // md, feed, strategy, oms, gateway; missing or -1 = not pinned
    std::size_t      queue_capacity = 1'024;
    bool             lockstep = false;    // in-process orders only
    bool             latency = false;
    std::size_t      latency_capacity = 200'000;  // samples per stage per thread (allocated when run starts)
};

struct NetworkFeedConfig {
    std::vector<MdLineSpec> lines;
    std::uint16_t recovery_port = 0;      // 0 = no TCP recovery
    int           first_packet_timeout_ms = 60'000;
    int           idle_timeout_ms = 2'000;
    std::int64_t  gap_timeout_ns = 10'000'000;
};

struct QueueReport {
    const char*   name = "";
    std::size_t   capacity = 0;
    std::uint64_t pushes = 0;
    std::uint64_t full_events = 0;   // pushes that found the ring full (backpressure)
    std::uint64_t high_water = 0;    // most messages ever waiting
    std::uint64_t consumer_sleeps = 0;  // Block policy: times the consumer slept
    std::uint64_t rings = 0;            // Block policy: eventfd wake-ups written
};

struct ThreadReport {
    std::string  name;
    int          cpu = -1;
    bool         pinned = false;
    std::int64_t cpu_ns = 0;
    std::int64_t wall_ns = 0;
};

class ThreadedSession {
public:
    // remote_orders: the factory makes TCP sessions (reports arrive on their own).
    ThreadedSession(AlgoConfig config, std::vector<Algo> algos, GatewayFactory make_gateway, bool remote_orders,
                    ThreadingConfig threading);
    ~ThreadedSession();
    ThreadedSession(const ThreadedSession&) = delete;
    ThreadedSession& operator=(const ThreadedSession&) = delete;

    // Called on the OMS thread for each new pipeline, like AlgoSession's hook.
    void set_pipeline_hook(PipelineHook hook);
    void set_limits_hook(std::function<void(RiskLimits&)> hook);
    void set_risk_log(std::string path);

    // Replays ticks: pace_tps ticks per second (0 = as fast as the threads go). Each tick's
    // arrival time (where latency starts) is its scheduled time. Rethrows a stage's error.
    void run_file(const std::vector<Tick>& ticks, std::int64_t pace_tps, bool pace_spin = false);
    // Binds the UDP sockets (and sets up recovery) now, so nothing the exchange sends from here
    // on is lost to an unbound port. Call before telling anyone to start sending.
    void open_network(const NetworkFeedConfig& feed);
    // Receives UDP market data until the session ends (open_network first). False if no packet
    // arrived in time.
    bool run_network();

    const AlgoConfig& config() const;
    const std::vector<Algo>& algos() const;
    const std::vector<std::vector<DayResult>>& all_results() const;
    std::size_t days() const;
    const LinkSummary& links() const;
    const InvariantTally& invariants() const;
    std::uint64_t risk_log_rows() const;
    bool risk_log_failed() const;
    std::uint64_t ticks() const;
    TimestampNs first_ts() const;
    TimestampNs last_ts() const;
    std::int64_t run_wall_ns() const;  // threads started -> all joined

    // Network mode, after run_network: packet counts and the sequencer's statistics.
    const MdReceiver* receiver() const;
    const MdSequencer* sequencer() const;

    std::vector<QueueReport> queues() const;
    std::vector<ThreadReport> threads() const;
    const LatencyRecorder* latency() const;  // every thread's samples merged; null unless enabled
    std::uint64_t late_events() const;       // reports for a pipeline already closed for the day (counted)
    std::uint64_t stashed_events() const;    // events the OMS took while waiting for room (cycle breaker)
    std::uint64_t view_retries() const;      // seqlock reads that overlapped a write

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

// Waits until mono_ns() >= t: sleeps while more than ~100 us remain, then spins (pacing).
// Returns at monotonic time t. Default: nanosleep until ~100 us before, then spin. spin = true
// spins the whole way (upgrade Phase 9, --pace-wait spin: keeps the core and its caches warm,
// at the cost of a full core).
void wait_until_ns(std::int64_t t, bool spin = false);

}  // namespace oms
