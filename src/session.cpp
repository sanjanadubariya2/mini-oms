#include "session.h"

#include "time_util.h"

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <stdexcept>
#include <utility>

namespace oms {

const char* algo_name(Algo a) {
    switch (a) {
        case Algo::Twap: return "TWAP";
        case Algo::Vwap: return "VWAP";
        case Algo::Pov: return "POV";
        case Algo::Iceberg: return "ICEBERG";
        case Algo::Passive: return "PASSIVE";
    }
    return "?";
}
const char* algo_slug(Algo a) {
    switch (a) {
        case Algo::Twap: return "twap";
        case Algo::Vwap: return "vwap";
        case Algo::Pov: return "pov";
        case Algo::Iceberg: return "iceberg";
        case Algo::Passive: return "passive";
    }
    return "?";
}
bool is_phase7(Algo a) { return a != Algo::Twap && a != Algo::Vwap; }
Algo parse_algo(const std::string& s) {
    for (Algo a : {Algo::Twap, Algo::Vwap, Algo::Pov, Algo::Iceberg, Algo::Passive}) {
        if (s == algo_slug(a)) return a;
    }
    throw std::invalid_argument("unknown algo '" + s + "' (twap, vwap, pov, iceberg, passive)");
}

ParentOrder parent_of(const AlgoConfig& c) {
    ParentOrder p;
    p.side = c.side;
    p.qty = c.qty;
    p.start_sec = c.start_sec;
    p.end_sec = c.end_sec;
    p.max_child = c.max_child;
    p.limit_px = c.limit_px;
    p.urgency = c.urgency;
    p.tick_size = c.tick_size;
    return p;
}

ProfileParams profile_of(const AlgoConfig& c) {
    ProfileParams p;
    p.method = c.profile;
    p.lookback = c.lookback;
    p.cap_pct = c.profile_cap_pct;
    p.blend_pct = c.blend_pct;
    return p;
}

RiskLimits algo_limits(const AlgoConfig& c) {
    RiskLimits l;
    l.max_order_qty = c.max_child;
    l.max_order_notional = 50'00'000 * kPaisePerRupee;  // Rs 50 lakh per child
    l.max_long_qty = c.qty;                             // never more than the parent order
    l.max_short_qty = c.qty;
    l.max_parent_qty = std::max<Qty>(c.qty, l.max_parent_qty);
    l.max_loss = 10'00'000 * kPaisePerRupee;            // Rs 10 lakh: an execution algo shouldn't
                                                        // stop just because the market moved
    return l;
}

// ---- building blocks (shared with ThreadedSession) ---------------------------

namespace {
// SplitMix64 finaliser: a fixed, portable bit mixer (no std:: distribution, so the same on every
// standard library).
std::uint64_t mix64(std::uint64_t z) {
    z += 0x9E37'79B9'7F4A'7C15ull;
    z = (z ^ (z >> 30)) * 0xBF58'476D'1CE4'E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D0'49BB'1331'11EBull;
    return z ^ (z >> 31);
}
}  // namespace

std::size_t first_run(SeqNum seq, std::size_t n) { return n > 1 ? static_cast<std::size_t>(mix64(seq) % n) : 0; }

RunPlan plan_run(Algo algo, const AlgoConfig& c, const std::vector<std::vector<Tick>>& history) {
    RunPlan run;
    const std::size_t n = bucket_count(c.start_sec, c.end_sec, c.slice_sec);
    switch (algo) {
        case Algo::Pov: {
            PovParams pp = c.pov;
            if (pp.rate_bps == 0) {  // Phase 8, walk-forward: calibrate from EARLIER days only
                std::vector<Qty> vols;
                const std::size_t d = history.size();
                const std::size_t first = c.lookback == 0 || d <= c.lookback ? 0 : d - c.lookback;
                for (std::size_t h = first; h < d; ++h) {
                    const WindowBenchmark b = window_benchmark(history[h], c.start_sec, c.end_sec);
                    if (b.volume > 0) vols.push_back(b.volume);
                }
                if (vols.empty()) {
                    run.skipped = "no earlier days to calibrate the POV rate from";
                    return run;
                }
                std::sort(vols.begin(), vols.end());
                const std::size_t m = vols.size();
                const Qty median = m % 2 ? vols[m / 2] : (vols[m / 2 - 1] + vols[m / 2]) / 2;
                // ours / (median + ours) = r  =>  r = parent / (median + parent), rounded up.
                const Qty den = median + c.qty;
                pp.rate_bps = std::clamp<std::int64_t>((c.qty * 10'000 + den - 1) / den, 1, 9'999);
                pp.max_rate_bps = std::max(pp.max_rate_bps, std::min<std::int64_t>(3 * pp.rate_bps, 9'999));
            }
            run.pov_rate_bps = pp.rate_bps;
            run.strategy = std::make_unique<PovStrategy>(parent_of(c), pp);
            return run;
        }
        case Algo::Iceberg:
            run.strategy = std::make_unique<IcebergStrategy>(parent_of(c), c.iceberg);
            return run;
        case Algo::Passive:  // rests against a TWAP schedule
            run.strategy = std::make_unique<PassiveStrategy>(
                parent_of(c), c.passive, build_schedule(c.qty, c.start_sec, c.slice_sec, std::vector<Qty>(n, 1)));
            return run;
        case Algo::Twap:
        case Algo::Vwap:
            break;
    }
    std::vector<Qty> weights(n, 1);
    if (algo == Algo::Vwap) {
        // Only whole earlier days: today's volume is unknown until it has happened.
        weights = vwap_weights(history, c.start_sec, c.end_sec, c.slice_sec, profile_of(c));
        Qty total = 0;
        for (Qty w : weights) total += w;
        if (total == 0) run.skipped = "no earlier days to build a volume profile from";
    }
    if (run.skipped.empty()) {
        run.strategy = std::make_unique<ScheduleStrategy>(
            c.side, build_schedule(c.qty, c.start_sec, c.slice_sec, weights), c.end_sec, c.max_child);
    }
    return run;
}

RiskLimits day_limits(const AlgoConfig& c, const std::function<void(RiskLimits&)>& adjust) {
    RiskLimits limits = algo_limits(c);
    if (adjust) adjust(limits);
    return limits;
}

void prepare_pipeline(Pipeline& p, const AlgoConfig& c, LatencyRecorder* latency, bool market_stale) {
    p.reserve(kReserveOrders);
    p.set_parent(c.side, c.qty);  // the day's parent order: children never exceed it
    p.set_latency_recorder(latency);
    p.set_market_stale(market_stale);
}

std::string day_invariant_failure(const Pipeline& p, const AlgoConfig& c) {
    std::string why;
    if (!p.oms().check_invariants(&why)) return "OMS: " + why;
    const RiskEngine& rk = p.risk();
    if (!rk.check_invariants(&why)) return "risk: " + why;
    const OmsStats& st = p.oms().stats();
    const bool buy = c.side == Side::Buy;
    if ((buy ? st.bought_qty : st.sold_qty) > c.qty) return "filled more than the parent order";
    if ((buy ? st.sold_qty : st.bought_qty) != 0) return "traded on the other side of the parent";
    const RiskLimits& l = rk.limits();
    if (rk.peak_worst_long() > l.max_long_qty) return "worst-case long exposure went above its limit";
    if (rk.peak_worst_short() > l.max_short_qty) return "worst-case short exposure went above its limit";
    return {};
}

DayResult close_run(Pipeline* pipeline, const std::string& skipped, std::int32_t date, Algo algo,
                    const WindowBenchmark& bench, const AlgoConfig& c, DayBook& book,
                    const std::vector<Tick>* day) {
    const bool buy = c.side == Side::Buy;
    DayResult r;
    r.date = date;
    r.bench = bench;
    // Over TCP, the last reports may still be on their way.
    if (pipeline) {
        r.unsettled = pipeline->settle(kSettleTimeoutMs);
        const RecoveryStats& rs = pipeline->recovery();
        book.links.outages += rs.outages;
        book.links.reconciliations += rs.reconciliations;
        book.links.status_requests += rs.status_requests;
        if (pipeline->phase() == LinkPhase::Failed) ++book.links.failed;
        ++book.invariants.checked;
        const std::string broken = day_invariant_failure(*pipeline, c);
        if (!broken.empty() && book.invariants.broken++ == 0) {
            book.invariants.first_failure = std::to_string(date) + " " + algo_slug(algo) + ": " + broken;
        }
        if (!book.risk_log.empty()) {  // off the hot path: the day is over
            const RiskDecisionLog& log = pipeline->risk().log();
            const std::string label = std::to_string(date) + "_" + algo_slug(algo);
            if (!log.write_csv(book.risk_log, label, true)) book.risk_log_failed = true;
            book.risk_log_rows += log.size();
        }
    }
    if (!bench.has_data) {
        r.skipped = "no ticks in the window";
    } else if (!skipped.empty()) {
        r.skipped = skipped;
    } else {
        const Pipeline& p = *pipeline;
        const OmsStats& st = p.oms().stats();
        r.filled = buy ? st.bought_qty : st.sold_qty;
        const Price notional = buy ? st.buy_notional : st.sell_notional;
        r.avg_px = r.filled > 0 ? (notional + r.filled / 2) / r.filled : 0;
        r.orders = st.orders;
        r.vs_vwap_bps = cost_bps(c.side, r.avg_px, bench.vwap);
        r.vs_arrival_bps = cost_bps(c.side, r.avg_px, bench.arrival_mid);
        r.risk_rejects = p.risk_refusals();
        r.held_intents = p.held_intents();
        r.anomalies = st.anomalies;
        r.late_fills = p.oms().late_fill_orders();
        r.cancels = st.cancels;
        r.cancelled_qty = st.cancelled_qty;
        r.fills = p.oms().fills();
        r.fill_count = r.fills.size();
        r.order_log.reserve(p.oms().order_count());
        for (OrderId id = 1; id <= p.oms().order_count(); ++id) {
            if (const Order* o = p.oms().find(id)) r.order_log.push_back(*o);
        }
        for (const Fill& f : r.fills) {
            const Order* o = p.oms().find(f.order_id);
            if (o && o->type == OrderType::Limit && o->tif == TimeInForce::Day) r.resting_qty += f.qty;
        }
        r.cancel_requests = st.cancel_requests;
        r.replace_requests = st.replace_requests;
        const Qty total = bench.volume + r.filled;
        r.participation_pct = total > 0 ? 100.0 * static_cast<double>(r.filled) / static_cast<double>(total) : 0;
        if (day) r.tracking_gap_pct = volume_tracking_gap_pct(r.fills, *day, c.qty, c.start_sec, c.end_sec, c.slice_sec);
    }
    return r;
}

// ---- AlgoSession ------------------------------------------------------------


AlgoSession::AlgoSession(AlgoConfig config, std::vector<Algo> algos, GatewayFactory make_gateway)
    : config_(config), algos_(std::move(algos)), make_gateway_(std::move(make_gateway)), results_(algos_.size()) {
    if (algos_.empty()) throw std::invalid_argument("no algos to run");
    bucket_count(config_.start_sec, config_.end_sec, config_.slice_sec);  // validates the window
}

void AlgoSession::on_tick(const Tick& t, std::int64_t rx_ns) {
    const std::int32_t date = ist_date(t.ts_ns);
    if (today_.empty() || date != date_) {
        if (!today_.empty()) end_day();
        date_ = date;
        start_day();
    }
    today_.push_back(t);
    // With the shared book the algos compete for the same liquidity and react to the same
    // tick, so whichever goes first takes the best prices. Which one goes first is drawn
    // from a hash of the tick's sequence number: deterministic (same replay, same order) and
    // with no period that a schedule could line up with (plain alternation would hand every
    // bucket start to the same algo when a bucket holds an even number of ticks). In touch
    // mode each pipeline has its own simulator, so the order makes no difference.
    const std::size_t n = runs_.size();
    const std::size_t first = first_run(t.seq, n);
    for (std::size_t k = 0; k < n; ++k) {
        Run& r = runs_[(first + k) % n];
        if (r.pipeline) r.pipeline->on_tick(t, rx_ns);
    }
}

void AlgoSession::add_order_fds(std::vector<int>& fds) const {
    for (const Run& r : runs_) {
        if (r.pipeline && r.pipeline->order_fd() >= 0) fds.push_back(r.pipeline->order_fd());
    }
}

void AlgoSession::poll_reports() {
    for (Run& r : runs_) {
        if (r.pipeline) r.pipeline->poll_reports();
    }
}

void AlgoSession::finish() {
    if (!today_.empty()) end_day();
}

void AlgoSession::start_day() {
    runs_.clear();
    // Room for a whole day up front (a day is about the size of the last one),
    // so storing ticks doesn't reallocate mid-session.
    today_.reserve(history_.empty() ? 1'024 : history_.back().size() + 256);
    for (const Algo algo : algos_) {
        RunPlan plan = plan_run(algo, config_, history_);
        Run run;
        run.skipped = std::move(plan.skipped);
        run.strategy = std::move(plan.strategy);
        run.pov_rate_bps = plan.pov_rate_bps;
        if (run.strategy) {
            const RiskLimits limits = day_limits(config_, adjust_limits_);
            run.pipeline = make_gateway_ ? std::make_unique<Pipeline>(*run.strategy, limits, make_gateway_())
                                         : std::make_unique<Pipeline>(*run.strategy, limits);
            prepare_pipeline(*run.pipeline, config_, latency_, market_stale_);
            if (on_pipeline_) on_pipeline_(*run.pipeline, date_, runs_.size());  // runs_ is filled in algo order
        }
        runs_.push_back(std::move(run));
    }
}

void AlgoSession::set_market_stale(bool stale) {
    market_stale_ = stale;
    for (Run& r : runs_) {
        if (r.pipeline) r.pipeline->set_market_stale(stale);
    }
}

void AlgoSession::end_day() {
    const WindowBenchmark bench = window_benchmark(today_, config_.start_sec, config_.end_sec);
    for (std::size_t i = 0; i < runs_.size(); ++i) {
        Run& run = runs_[i];
        results_[i].push_back(
            close_run(run.pipeline.get(), run.skipped, date_, algos_[i], bench, config_, book_, &today_));
        DayResult& r = results_[i].back();
        r.pov_rate_bps = run.pov_rate_bps;
        if (const auto* s = dynamic_cast<const ScheduleStrategy*>(run.strategy.get())) r.schedule = s->steps();
        if (const auto* s = dynamic_cast<const PassiveStrategy*>(run.strategy.get())) r.schedule = s->steps();
    }
    runs_.clear();
    history_.push_back(std::move(today_));
    today_.clear();
}

// ---- reporting --------------------------------------------------------------

namespace {

void print_table(Algo algo, const AlgoConfig& c, const std::vector<DayResult>& rows) {
    std::printf("\n== %s  %s %lld shares/day  %s-%s IST  %d-min buckets  max child %lld\n", algo_name(algo),
                to_string(c.side), static_cast<long long>(c.qty), format_hhmm(c.start_sec).c_str(),
                format_hhmm(c.end_sec).c_str(), c.slice_sec / 60, static_cast<long long>(c.max_child));
    if (algo == Algo::Vwap && (c.profile != ProfileMethod::Sum || c.blend_pct > 0 || c.lookback != 5)) {
        std::printf("   profile %s over %s, cap %lld%%, %lld%% TWAP blend\n", to_string(c.profile),
                    c.lookback == 0 ? "all earlier days" : (std::to_string(c.lookback) + " earlier days").c_str(),
                    static_cast<long long>(c.profile_cap_pct), static_cast<long long>(c.blend_pct));
    }
    if (is_phase7(algo)) {
        std::printf("   urgency %s, parent limit %s", to_string(c.urgency),
                    c.limit_px > 0 ? format_price(c.limit_px).c_str() : "none");
        if (algo == Algo::Pov) {
            std::printf(", rate %.2f%% (final %d min: %.2f%%), min child %lld%s",
                        static_cast<double>(c.pov.rate_bps) / 100.0, c.pov.catchup_sec / 60,
                        static_cast<double>(c.pov.max_rate_bps) / 100.0, static_cast<long long>(c.pov.min_child),
                        c.pov.tape_includes_own ? ", own fills taken off the tape" : "");
        } else if (algo == Algo::Iceberg) {
            std::printf(", display %lld, re-peg %d ticks (broker-side replenishment, not a native iceberg)",
                        static_cast<long long>(c.iceberg.display_qty), c.iceberg.reprice_ticks);
        } else {
            std::printf(", offset %d ticks, reprice %d ticks, final %d min", c.passive.offset_ticks,
                        c.passive.reprice_ticks, c.passive.catchup_sec / 60);
        }
        std::printf("\n");
    }
    std::printf("%-10s  %11s  %6s  %9s  %9s  %9s  %10s  %10s\n", "date", "filled", "orders", "avg px", "mkt VWAP",
                "arrival", "vs VWAP", "vs arrival");

    double sum_vwap = 0, sum_arrival = 0;
    int counted = 0;
    std::uint64_t total_orders = 0, total_late = 0, total_cancels = 0;
    Qty total_cancelled_qty = 0;
    for (const DayResult& r : rows) {
        const std::string date = format_date(r.date);
        if (!r.skipped.empty()) {
            std::printf("%-10s  skipped: %s\n", date.c_str(), r.skipped.c_str());
            continue;
        }
        const std::string filled = std::to_string(r.filled) + "/" + std::to_string(c.qty);
        if (r.filled == 0) {  // possible with the book (no liquidity left); no price to compare
            std::printf("%-10s  %11s  %6llu  %9s  %9s  %9s  %10s  %10s\n", date.c_str(), filled.c_str(),
                        static_cast<unsigned long long>(r.orders), "-", format_price(r.bench.vwap).c_str(),
                        format_price(r.bench.arrival_mid).c_str(), "no fills", "no fills");
            std::printf("%-10s  ^ %llu risk rejects, %llu OMS anomalies, %llu orders unanswered at day end; "
                        "left out of the mean\n",
                        "", static_cast<unsigned long long>(r.risk_rejects),
                        static_cast<unsigned long long>(r.anomalies), static_cast<unsigned long long>(r.unsettled));
            total_orders += r.orders;
            total_cancels += r.cancels;
            total_cancelled_qty += r.cancelled_qty;
            continue;
        }
        std::printf("%-10s  %11s  %6llu  %9s  %9s  %9s  %+7.1f bp  %+7.1f bp\n", date.c_str(), filled.c_str(),
                    static_cast<unsigned long long>(r.orders), format_price(r.avg_px).c_str(),
                    format_price(r.bench.vwap).c_str(), format_price(r.bench.arrival_mid).c_str(), r.vs_vwap_bps,
                    r.vs_arrival_bps);
        if (r.risk_rejects > 0 || r.anomalies > 0 || r.unsettled > 0 || r.held_intents > 0) {
            std::printf("%-10s  ^ %llu risk rejects, %llu OMS anomalies, %llu orders unanswered at day end", "",
                        static_cast<unsigned long long>(r.risk_rejects), static_cast<unsigned long long>(r.anomalies),
                        static_cast<unsigned long long>(r.unsettled));
            if (r.held_intents > 0) {
                std::printf(", %llu intents held while the order link was down",
                            static_cast<unsigned long long>(r.held_intents));
            }
            std::printf("\n");
        }
        sum_vwap += r.vs_vwap_bps;
        sum_arrival += r.vs_arrival_bps;
        total_orders += r.orders;
        total_late += r.late_fills;
        total_cancels += r.cancels;
        total_cancelled_qty += r.cancelled_qty;
        ++counted;
    }
    if (counted > 0) {
        std::printf("%-10s  %11s  %6s  %9s  %9s  %9s  %+7.1f bp  %+7.1f bp\n", "mean", "", "", "", "", "",
                    sum_vwap / counted, sum_arrival / counted);
    }
    if (total_late > 0) {
        std::printf("late fills: %llu of %llu orders filled on a later tick than the one they were decided on\n",
                    static_cast<unsigned long long>(total_late), static_cast<unsigned long long>(total_orders));
    }
    if (total_cancels > 0 && is_phase7(algo)) {
        std::printf("cancelled: %llu of %llu orders ended cancelled, %lld shares unfilled (IOC remainders, and the "
                    "strategy's own cancels: re-pricing, window end)\n",
                    static_cast<unsigned long long>(total_cancels), static_cast<unsigned long long>(total_orders),
                    static_cast<long long>(total_cancelled_qty));
    } else if (total_cancels > 0) {  // only with the order book: the touch model always fills in full
        std::printf("partial fills: %llu of %llu orders ran out of book liquidity; %lld shares cancelled "
                    "(IOC remainder) and re-sent later by the schedule\n",
                    static_cast<unsigned long long>(total_cancels), static_cast<unsigned long long>(total_orders),
                    static_cast<long long>(total_cancelled_qty));
    }
}

// Mean cost vs market VWAP of both algos, over the days where both ran.
void print_comparison(const std::vector<DayResult>& twap, const std::vector<DayResult>& vwap) {
    double t = 0, v = 0;
    int n = 0;
    for (const DayResult& a : twap) {
        for (const DayResult& b : vwap) {
            if (a.date == b.date && a.skipped.empty() && b.skipped.empty() && a.filled > 0 && b.filled > 0) {
                t += a.vs_vwap_bps;
                v += b.vs_vwap_bps;
                ++n;
            }
        }
    }
    if (n == 0) return;
    std::printf("\n== TWAP vs VWAP on the %d day(s) both ran (cost vs market VWAP, lower is better)\n", n);  // and both filled
    std::printf("TWAP %+.1f bp   VWAP %+.1f bp\n", t / n, v / n);
}

// Phase 7: every algo side by side, over the days on which all of them ran.
void print_strategy_comparison(const AlgoConfig& c, const std::vector<Algo>& algos,
                               const std::vector<std::vector<DayResult>>& results) {
    std::vector<std::int32_t> days;
    for (const DayResult& r : results[0]) {
        bool all = r.skipped.empty();
        for (std::size_t i = 1; i < algos.size() && all; ++i) {
            all = std::any_of(results[i].begin(), results[i].end(),
                              [&](const DayResult& o) { return o.date == r.date && o.skipped.empty(); });
        }
        if (all) days.push_back(r.date);
    }
    std::printf("\n== strategy comparison: means over the %zu day(s) every algo ran (cost: + = worse)\n", days.size());
    if (days.empty()) return;
    std::printf("%-8s  %9s  %9s  %10s  %10s  %8s  %6s  %6s  %7s  %9s\n", "algo", "complete", "filled", "vs VWAP",
                "vs arrival", "partic.", "orders", "fills", "resting", "track gap");
    for (std::size_t i = 0; i < algos.size(); ++i) {
        double complete = 0, vw = 0, arr = 0, part = 0, gap = 0, orders = 0, fills = 0, filled = 0, resting = 0;
        int priced = 0;
        for (const DayResult& r : results[i]) {
            if (std::find(days.begin(), days.end(), r.date) == days.end()) continue;
            complete += 100.0 * static_cast<double>(r.filled) / static_cast<double>(c.qty);
            filled += static_cast<double>(r.filled);
            resting += static_cast<double>(r.resting_qty);
            part += r.participation_pct;
            gap += r.tracking_gap_pct;
            orders += static_cast<double>(r.orders);
            fills += static_cast<double>(r.fill_count);
            if (r.filled > 0) {
                vw += r.vs_vwap_bps;
                arr += r.vs_arrival_bps;
                ++priced;
            }
        }
        const double n = static_cast<double>(days.size());
        char vws[32] = "no fills", arrs[32] = "no fills";
        if (priced > 0) {
            std::snprintf(vws, sizeof vws, "%+7.1f bp", vw / priced);
            std::snprintf(arrs, sizeof arrs, "%+7.1f bp", arr / priced);
        }
        std::printf("%-8s  %8.1f%%  %9.0f  %10s  %10s  %7.3f%%  %6.0f  %6.0f  %6.0f%%  %7.1f pp\n", algo_name(algos[i]),
                    complete / n, filled / n, vws, arrs, part / n, orders / n, fills / n,
                    filled > 0 ? 100.0 * resting / filled : 0.0, gap / n);
    }
    std::printf("partic. = our share of all volume in the window (ours included); track gap = mean distance of our\n"
                "filled share from the market's volume curve at each bucket end (0 = in step with the market);\n"
                "resting = share of the filled quantity done by resting (DAY limit) orders\n");
}

}  // namespace

void print_algo_results(const AlgoSession& s) { print_algo_results(s.config(), s.algos(), s.all_results()); }

void print_algo_results(const AlgoConfig& c, const std::vector<Algo>& algos,
                        const std::vector<std::vector<DayResult>>& results) {
    for (std::size_t i = 0; i < algos.size(); ++i) print_table(algos[i], c, results[i]);

    std::size_t twap = algos.size(), vwap = algos.size();
    bool phase7 = c.metrics;
    for (std::size_t i = 0; i < algos.size(); ++i) {
        if (algos[i] == Algo::Twap) twap = i;
        else if (algos[i] == Algo::Vwap) vwap = i;
        else phase7 = true;
    }
    if (twap < algos.size() && vwap < algos.size()) print_comparison(results[twap], results[vwap]);
    if (phase7) print_strategy_comparison(c, algos, results);
}

std::vector<std::string> write_algo_results(const AlgoSession& s, const std::string& dir) {
    return write_algo_results(s.config(), s.algos(), s.all_results(), dir);
}

std::vector<std::string> write_algo_results(const AlgoConfig& c, const std::vector<Algo>& algos,
                                            const std::vector<std::vector<DayResult>>& results,
                                            const std::string& dir) {
    std::vector<std::string> written;

    const std::string days_path = dir + "/algo_days.csv";
    std::ofstream days(days_path);
    if (!days) throw std::runtime_error("cannot write " + days_path);
    days << "algo,date,side,parent_qty,filled_qty,orders,avg_px,mkt_vwap,arrival_mid,cost_vs_vwap_bps,"
            "cost_vs_arrival_bps,late_fill_orders\n";
    for (std::size_t i = 0; i < algos.size(); ++i) {
        for (const DayResult& r : results[i]) {
            if (!r.skipped.empty()) continue;
            char bps[64] = ",";  // no fills: no average price and no cost (empty fields)
            if (r.filled > 0) std::snprintf(bps, sizeof bps, "%.2f,%.2f", r.vs_vwap_bps, r.vs_arrival_bps);
            days << algo_slug(algos[i]) << ',' << format_date(r.date) << ',' << to_string(c.side) << ','
                 << c.qty << ',' << r.filled << ',' << r.orders << ',' << (r.filled > 0 ? format_price(r.avg_px) : "")
                 << ','
                 << format_price(r.bench.vwap) << ',' << format_price(r.bench.arrival_mid) << ',' << bps << ','
                 << r.late_fills << '\n';
        }
    }
    written.push_back(days_path);

    for (std::size_t i = 0; i < algos.size(); ++i) {
        const std::string path = dir + "/fills_" + algo_slug(algos[i]) + ".csv";
        std::ofstream out(path);
        if (!out) throw std::runtime_error("cannot write " + path);
        out << "date,ts_ns,order_id,side,qty,px\n";
        for (const DayResult& r : results[i]) {
            for (const Fill& f : r.fills) {
                out << format_date(r.date) << ',' << f.ts_ns << ',' << f.order_id << ',' << to_string(f.side) << ','
                    << f.qty << ',' << format_price(f.px) << '\n';
            }
        }
        written.push_back(path);
    }

    bool phase7 = c.metrics;
    for (Algo a : algos) phase7 = phase7 || is_phase7(a);
    if (phase7) {  // only then: earlier runs keep exactly the files they had
        const std::string path = dir + "/algo_metrics.csv";
        std::ofstream out(path);
        if (!out) throw std::runtime_error("cannot write " + path);
        out << "algo,date,parent_qty,filled_qty,completion_pct,orders,fills,cancel_requests,replace_requests,"
               "cost_vs_vwap_bps,cost_vs_arrival_bps,participation_pct,tracking_gap_pct,window_volume,resting_qty,"
               "risk_rejects,exchange_cancels,cancelled_qty,anomalies,unsettled,pov_rate_bps\n";
        char buf[256];
        for (std::size_t i = 0; i < algos.size(); ++i) {
            for (const DayResult& r : results[i]) {
                if (!r.skipped.empty()) continue;
                char bps[64] = ",";
                if (r.filled > 0) std::snprintf(bps, sizeof bps, "%.2f,%.2f", r.vs_vwap_bps, r.vs_arrival_bps);
                std::snprintf(buf, sizeof buf,
                              "%s,%s,%lld,%lld,%.2f,%llu,%llu,%llu,%llu,%s,%.4f,%.2f,%lld,%lld,%llu,%llu,%lld,%llu,%llu,%lld\n",
                              algo_slug(algos[i]), format_date(r.date).c_str(), static_cast<long long>(c.qty),
                              static_cast<long long>(r.filled),
                              100.0 * static_cast<double>(r.filled) / static_cast<double>(c.qty),
                              static_cast<unsigned long long>(r.orders), static_cast<unsigned long long>(r.fill_count),
                              static_cast<unsigned long long>(r.cancel_requests),
                              static_cast<unsigned long long>(r.replace_requests), bps, r.participation_pct,
                              r.tracking_gap_pct, static_cast<long long>(r.bench.volume),
                              static_cast<long long>(r.resting_qty), static_cast<unsigned long long>(r.risk_rejects),
                              static_cast<unsigned long long>(r.cancels), static_cast<long long>(r.cancelled_qty),
                              static_cast<unsigned long long>(r.anomalies), static_cast<unsigned long long>(r.unsettled),
                              static_cast<long long>(r.pov_rate_bps));
                out << buf;
            }
        }
        written.push_back(path);

        // Phase 8 execution logs, for independent reconciliation (tools/tca.py).
        for (std::size_t i = 0; i < algos.size(); ++i) {
            const std::string opath = dir + "/orders_" + algo_slug(algos[i]) + ".csv";
            std::ofstream o(opath);
            if (!o) throw std::runtime_error("cannot write " + opath);
            o << "date,order_id,side,type,tif,qty,limit_px,cum_qty,cum_notional_paise,status,created_ts_ns\n";
            for (const DayResult& r : results[i]) {
                for (const Order& x : r.order_log) {
                    o << format_date(r.date) << ',' << x.id << ',' << to_string(x.side) << ','
                      << (x.type == OrderType::Market ? "market" : "limit") << ','
                      << (x.tif == TimeInForce::Day ? "day" : x.tif == TimeInForce::Ioc ? "ioc" : "fok") << ','
                      << x.qty << ',' << x.limit_px << ',' << x.cum_qty << ',' << x.cum_notional << ','
                      << to_string(x.status) << ',' << x.created_ns << '\n';
                }
            }
            written.push_back(opath);
            const std::string spath = dir + "/schedule_" + algo_slug(algos[i]) + ".csv";
            std::ofstream sc(spath);
            if (!sc) throw std::runtime_error("cannot write " + spath);
            sc << "date,start_sec,cum_qty\n";
            for (const DayResult& r : results[i]) {
                for (const ScheduleStep& st : r.schedule) {
                    sc << format_date(r.date) << ',' << st.start_sec << ',' << st.cum_qty << '\n';
                }
            }
            written.push_back(spath);
        }
    }
    return written;
}

}  // namespace oms
