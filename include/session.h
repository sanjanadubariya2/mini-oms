#pragma once

// Runs TWAP and/or VWAP over a stream of ticks, one fresh pipeline per IST
// trading day. Ticks arrive one at a time, from a file or from the network:
// a change of date closes the day and opens the next.
//
// Each day is its own experiment (flat position, empty OMS), judged against
// what the market did in that day's window. VWAP's volume profile comes from
// the days already seen, so the first day has no VWAP run.

#include "analytics.h"
#include "exec_algos.h"
#include "gateway.h"
#include "pipeline.h"
#include "risk.h"
#include "strategy.h"
#include "types.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace oms {

// Pov, Iceberg, Passive: upgrade Phase 7 (exec_algos.h), single-threaded only.
enum class Algo { Twap, Vwap, Pov, Iceberg, Passive };
bool is_phase7(Algo a);         // needs order control or is new: not in the threaded mode
Algo parse_algo(const std::string& s);  // "twap" | "vwap" | "pov" | "iceberg" | "passive"
const char* algo_name(Algo a);  // "TWAP"
const char* algo_slug(Algo a);  // "twap"

struct AlgoConfig {
    Side         side      = Side::Buy;
    Qty          qty       = 5'000;               // parent order, per day
    std::int32_t start_sec = 9 * 3600 + 30 * 60;  // window, IST seconds since midnight
    std::int32_t end_sec   = 15 * 3600;
    std::int32_t slice_sec = 5 * 60;              // bucket length
    Qty          max_child = 500;
    std::size_t  lookback  = 5;                   // days of history for the VWAP profile (0 = all)
    // Phase 7
    Urgency       urgency   = Urgency::Medium;
    Price         limit_px  = 0;                  // parent limit, paise; 0 = none
    Price         tick_size = 5;                  // the exchange's grid (passive prices)
    ProfileMethod profile   = ProfileMethod::Sum; // VWAP profile; Sum + blend 0 = the earlier profile
    std::int64_t  profile_cap_pct = 200;
    std::int64_t  blend_pct = 0;                  // VWAP: % of a flat (TWAP) profile mixed in
    PovParams     pov;
    IcebergParams iceberg;
    PassiveParams passive;
    bool          metrics   = false;              // write algo_metrics.csv and print the comparison
};
ParentOrder parent_of(const AlgoConfig& c);
ProfileParams profile_of(const AlgoConfig& c);

RiskLimits algo_limits(const AlgoConfig& c);

struct DayResult {
    std::int32_t      date = 0;
    std::string       skipped;  // non-empty: the algo did not run this day, and why
    Qty               filled = 0;
    std::uint64_t     orders = 0;
    Price             avg_px = 0;
    WindowBenchmark   bench;
    double            vs_vwap_bps    = 0;
    double            vs_arrival_bps = 0;
    std::uint64_t     risk_rejects = 0;
    std::uint64_t     held_intents = 0;  // not sent: the order link was down or reconciling
    std::uint64_t     anomalies    = 0;
    std::uint64_t     late_fills   = 0;  // orders filled on a later tick than decided (network latency)
    std::uint64_t     unsettled    = 0;  // orders still open at the end of the day
    std::uint64_t     cancels       = 0;  // orders whose remainder the exchange cancelled (book model)
    Qty               cancelled_qty = 0;
    // Phase 7 comparison
    std::uint64_t     fill_count        = 0;
    double            participation_pct = 0;  // filled / (window market volume + filled)
    double            tracking_gap_pct  = 0;  // volume_tracking_gap_pct (needs the day's ticks)
    Qty               resting_qty       = 0;  // filled by DAY limit orders (resting / passive children)
    std::uint64_t     cancel_requests   = 0;  // sent by the strategy (iceberg, passive)
    std::uint64_t     replace_requests  = 0;
    std::vector<Fill> fills;
    // Phase 8 execution log (written with algo_metrics.csv)
    std::int64_t              pov_rate_bps = 0;  // POV: the rate used today (calibrated when auto)
    std::vector<Order>        order_log;         // every order of the day, final state
    std::vector<ScheduleStep> schedule;          // TWAP / VWAP / passive: the day's target
};

// Makes the order gateway for one pipeline, e.g. a new TCP session.
// Empty = fill in-process with an ExchangeSim.
using GatewayFactory = std::function<std::unique_ptr<OrderGateway>()>;
// Called for each new pipeline (e.g. to attach a journal): date (YYYYMMDD) and algo index.
using PipelineHook = std::function<void(Pipeline& p, std::int32_t date, std::size_t algo_index)>;

// Order-link recovery across every pipeline of the run (Phase 3).
struct LinkSummary {
    std::uint64_t outages         = 0;
    std::uint64_t reconciliations = 0;
    std::uint64_t failed          = 0;  // pipelines that ended the day halted
    std::uint64_t status_requests = 0;
};

// Per-run bookkeeping that outlives the day's pipelines.
// Final phase: every pipeline's accounting is checked when its day closes (off the hot path).
// A failure is a bug, never a market condition: the program reports it and exits non-zero.
struct InvariantTally {
    std::uint64_t checked = 0;      // pipeline-days checked
    std::uint64_t broken  = 0;
    std::string   first_failure;    // "YYYYMMDD algo: reason" of the first broken one
};

struct DayBook {
    LinkSummary   links;
    std::string   risk_log;             // CSV the risk decision logs are appended to; empty = off
    std::uint64_t risk_log_rows = 0;
    bool          risk_log_failed = false;
    InvariantTally invariants;
};

// The day-end checks on one pipeline. Empty if all hold, else the first that failed:
// OMS accounting (cum qty / notional == its fills, reservations match states, position ==
// bought - sold), risk accounting (reservations == the OMS's, parent filled + working <= parent),
// filled <= the parent order, nothing traded on the other side, and the peak worst-case long /
// short exposure never above its limit.
std::string day_invariant_failure(const Pipeline& p, const AlgoConfig& c);

// ---- building blocks, shared by AlgoSession and ThreadedSession (Phase 5) ----------------
inline constexpr int         kSettleTimeoutMs = 2'000;
inline constexpr std::size_t kReserveOrders = 4'096;  // per pipeline per day; more only costs a reallocation
// Which pipeline handles a tick first (shared book: the first takes the best prices).
// Deterministic: a hash of the tick's sequence number.
std::size_t first_run(SeqNum seq, std::size_t n);
struct RunPlan {
    std::string                       skipped;   // non-empty: no pipeline today, and why
    std::unique_ptr<Strategy>         strategy;  // null if skipped
    std::int64_t                      pov_rate_bps = 0;  // POV: the rate chosen (calibrated if auto)
};
// The day's strategy for one algo; VWAP's profile comes from `history` (the days before).
RunPlan plan_run(Algo algo, const AlgoConfig& c, const std::vector<std::vector<Tick>>& history);
RiskLimits day_limits(const AlgoConfig& c, const std::function<void(RiskLimits&)>& adjust);
// Reservation, parent order, latency recorder and stale flag of a new day's pipeline.
void prepare_pipeline(Pipeline& p, const AlgoConfig& c, LatencyRecorder* latency, bool market_stale);
// Ends one algo's day: settles the pipeline (waits for reports still in flight), adds its link
// and risk-log figures to `book`, and returns the day's result. pipeline may be null (skipped).
// `day` (optional): the day's ticks, for the volume-tracking figure.
DayResult close_run(Pipeline* pipeline, const std::string& skipped, std::int32_t date, Algo algo,
                    const WindowBenchmark& bench, const AlgoConfig& c, DayBook& book,
                    const std::vector<Tick>* day = nullptr);

class AlgoSession {
public:
    AlgoSession(AlgoConfig config, std::vector<Algo> algos, GatewayFactory make_gateway = {});

    // Every pipeline created from now on times its stages into `recorder`.
    void set_latency_recorder(LatencyRecorder* recorder) { latency_ = recorder; }
    void set_pipeline_hook(PipelineHook hook) { on_pipeline_ = std::move(hook); }
    // Phase 4. Adjusts the risk limits of every pipeline created from now on (after algo_limits()).
    void set_limits_hook(std::function<void(RiskLimits&)> hook) { adjust_limits_ = std::move(hook); }
    // Appends every pipeline's risk decision log to `path` (CSV) at the end of its day. Empty = off.
    void set_risk_log(std::string path) { book_.risk_log = std::move(path); }
    std::uint64_t risk_log_rows() const { return book_.risk_log_rows; }
    bool risk_log_failed() const { return book_.risk_log_failed; }
    // The market-data feed is (not) trustworthy right now: applies to every pipeline, current
    // and future, until changed.
    void set_market_stale(bool stale);
    const LinkSummary& links() const { return book_.links; }
    const InvariantTally& invariants() const { return book_.invariants; }

    // rx_ns: when the tick was read off the network (mono_ns), 0 if unknown.
    void on_tick(const Tick& t, std::int64_t rx_ns = 0);
    void finish();  // closes the last day; call once after the last tick

    // For an event loop: the order-session sockets of today's pipelines, and
    // handing whatever reports have arrived on them to the OMSs.
    void add_order_fds(std::vector<int>& fds) const;
    void poll_reports();

    const AlgoConfig& config() const { return config_; }
    const std::vector<Algo>& algos() const { return algos_; }
    const std::vector<DayResult>& results(std::size_t algo_index) const { return results_[algo_index]; }
    const std::vector<std::vector<DayResult>>& all_results() const { return results_; }
    std::size_t days() const { return history_.size(); }

private:
    struct Run {
        std::string                       skipped;
        std::unique_ptr<Strategy>         strategy;
        std::unique_ptr<Pipeline>         pipeline;
        std::int64_t                      pov_rate_bps = 0;
    };

    void start_day();
    void end_day();

    AlgoConfig                          config_;
    std::vector<Algo>                   algos_;
    GatewayFactory                      make_gateway_;
    LatencyRecorder*                    latency_ = nullptr;
    PipelineHook                        on_pipeline_;
    std::function<void(RiskLimits&)>    adjust_limits_;
    DayBook                             book_;
    bool                                market_stale_ = false;
    std::vector<std::vector<Tick>>      history_;  // completed days
    std::vector<Tick>                   today_;
    std::int32_t                        date_ = 0;
    std::vector<Run>                    runs_;     // today's run per algo
    std::vector<std::vector<DayResult>> results_;  // per algo, per day
};

// One table per algo, then a TWAP-vs-VWAP line when both ran.
void print_algo_results(const AlgoSession& s);
void print_algo_results(const AlgoConfig& c, const std::vector<Algo>& algos,
                        const std::vector<std::vector<DayResult>>& results);

// Writes <dir>/algo_days.csv and <dir>/fills_<algo>.csv. Returns the paths.
std::vector<std::string> write_algo_results(const AlgoSession& s, const std::string& dir);
std::vector<std::string> write_algo_results(const AlgoConfig& c, const std::vector<Algo>& algos,
                                            const std::vector<std::vector<DayResult>>& results,
                                            const std::string& dir);

}  // namespace oms
