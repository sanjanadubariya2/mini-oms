#pragma once

// Runs TWAP and/or VWAP over a stream of ticks, one fresh pipeline per IST
// trading day. Ticks arrive one at a time, from a file or from the network:
// a change of date closes the day and opens the next.
//
// Each day is its own experiment (flat position, empty OMS), judged against
// what the market did in that day's window. VWAP's volume profile comes from
// the days already seen, so the first day has no VWAP run.

#include "analytics.h"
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

enum class Algo { Twap, Vwap };
const char* algo_name(Algo a);  // "TWAP"
const char* algo_slug(Algo a);  // "twap"

struct AlgoConfig {
    Side         side      = Side::Buy;
    Qty          qty       = 5'000;               // parent order, per day
    std::int32_t start_sec = 9 * 3600 + 30 * 60;  // window, IST seconds since midnight
    std::int32_t end_sec   = 15 * 3600;
    std::int32_t slice_sec = 5 * 60;              // bucket length
    Qty          max_child = 500;
    std::size_t  lookback  = 5;                   // days of history for the VWAP profile
};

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
    std::vector<Fill> fills;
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

class AlgoSession {
public:
    AlgoSession(AlgoConfig config, std::vector<Algo> algos, GatewayFactory make_gateway = {});

    // Every pipeline created from now on times its stages into `recorder`.
    void set_latency_recorder(LatencyRecorder* recorder) { latency_ = recorder; }
    void set_pipeline_hook(PipelineHook hook) { on_pipeline_ = std::move(hook); }
    // Phase 4. Adjusts the risk limits of every pipeline created from now on (after algo_limits()).
    void set_limits_hook(std::function<void(RiskLimits&)> hook) { adjust_limits_ = std::move(hook); }
    // Appends every pipeline's risk decision log to `path` (CSV) at the end of its day. Empty = off.
    void set_risk_log(std::string path) { risk_log_ = std::move(path); }
    std::uint64_t risk_log_rows() const { return risk_log_rows_; }
    bool risk_log_failed() const { return risk_log_failed_; }
    // The market-data feed is (not) trustworthy right now: applies to every pipeline, current
    // and future, until changed.
    void set_market_stale(bool stale);
    const LinkSummary& links() const { return links_; }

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
    std::size_t days() const { return history_.size(); }

private:
    struct Run {
        std::string                       skipped;
        std::unique_ptr<ScheduleStrategy> strategy;
        std::unique_ptr<Pipeline>         pipeline;
    };

    void start_day();
    void end_day();

    AlgoConfig                          config_;
    std::vector<Algo>                   algos_;
    GatewayFactory                      make_gateway_;
    LatencyRecorder*                    latency_ = nullptr;
    PipelineHook                        on_pipeline_;
    std::function<void(RiskLimits&)>    adjust_limits_;
    std::string                         risk_log_;
    std::uint64_t                       risk_log_rows_ = 0;
    bool                                risk_log_failed_ = false;
    bool                                market_stale_ = false;
    LinkSummary                         links_;
    std::vector<std::vector<Tick>>      history_;  // completed days
    std::vector<Tick>                   today_;
    std::int32_t                        date_ = 0;
    std::vector<Run>                    runs_;     // today's run per algo
    std::vector<std::vector<DayResult>> results_;  // per algo, per day
};

// One table per algo, then a TWAP-vs-VWAP line when both ran.
void print_algo_results(const AlgoSession& s);

// Writes <dir>/algo_days.csv and <dir>/fills_<algo>.csv. Returns the paths.
std::vector<std::string> write_algo_results(const AlgoSession& s, const std::string& dir);

}  // namespace oms
