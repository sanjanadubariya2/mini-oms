#include "session.h"

#include "time_util.h"

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <stdexcept>
#include <utility>

namespace oms {

const char* algo_name(Algo a) { return a == Algo::Twap ? "TWAP" : "VWAP"; }
const char* algo_slug(Algo a) { return a == Algo::Twap ? "twap" : "vwap"; }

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

// ---- AlgoSession ------------------------------------------------------------

namespace {
constexpr int kSettleTimeoutMs = 2'000;
constexpr std::size_t kReserveOrders = 4'096;  // per pipeline per day; more only costs a reallocation
}

AlgoSession::AlgoSession(AlgoConfig config, std::vector<Algo> algos, GatewayFactory make_gateway)
    : config_(config), algos_(std::move(algos)), make_gateway_(std::move(make_gateway)), results_(algos_.size()) {
    if (algos_.empty()) throw std::invalid_argument("no algos to run");
    bucket_count(config_.start_sec, config_.end_sec, config_.slice_sec);  // validates the window
}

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
    const std::size_t first = n > 1 ? static_cast<std::size_t>(mix64(t.seq) % n) : 0;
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
    const std::size_t n = bucket_count(config_.start_sec, config_.end_sec, config_.slice_sec);

    for (const Algo algo : algos_) {
        Run run;
        std::vector<Qty> weights(n, algo == Algo::Twap ? 1 : 0);

        if (algo == Algo::Vwap) {
            const std::size_t d = history_.size();
            const std::size_t first = d > config_.lookback ? d - config_.lookback : 0;
            Qty total = 0;
            for (std::size_t h = first; h < d; ++h) {
                const std::vector<Qty> v = bucket_volumes(history_[h], config_.start_sec, config_.end_sec,
                                                          config_.slice_sec);
                for (std::size_t i = 0; i < n; ++i) {
                    weights[i] += v[i];
                    total += v[i];
                }
            }
            if (total == 0) run.skipped = "no earlier days to build a volume profile from";
        }

        if (run.skipped.empty()) {
            run.strategy = std::make_unique<ScheduleStrategy>(
                config_.side, build_schedule(config_.qty, config_.start_sec, config_.slice_sec, weights),
                config_.end_sec, config_.max_child);
            RiskLimits limits = algo_limits(config_);
            if (adjust_limits_) adjust_limits_(limits);
            run.pipeline = make_gateway_ ? std::make_unique<Pipeline>(*run.strategy, limits, make_gateway_())
                                         : std::make_unique<Pipeline>(*run.strategy, limits);
            run.pipeline->reserve(kReserveOrders);
            run.pipeline->set_parent(config_.side, config_.qty);  // the day's parent order: children never exceed it
            run.pipeline->set_latency_recorder(latency_);
            run.pipeline->set_market_stale(market_stale_);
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
    const bool buy = config_.side == Side::Buy;

    for (std::size_t i = 0; i < runs_.size(); ++i) {
        Run& run = runs_[i];
        DayResult r;
        r.date = date_;
        r.bench = bench;

        // Over TCP, the last reports may still be on their way.
        if (run.pipeline) {
            r.unsettled = run.pipeline->settle(kSettleTimeoutMs);
            const RecoveryStats& rs = run.pipeline->recovery();
            links_.outages += rs.outages;
            links_.reconciliations += rs.reconciliations;
            links_.status_requests += rs.status_requests;
            if (run.pipeline->phase() == LinkPhase::Failed) ++links_.failed;
            if (!risk_log_.empty()) {  // off the hot path: the day is over
                const RiskDecisionLog& log = run.pipeline->risk().log();
                const std::string label = std::to_string(date_) + "_" + algo_slug(algos_[i]);
                if (!log.write_csv(risk_log_, label, true)) risk_log_failed_ = true;
                risk_log_rows_ += log.size();
            }
        }

        if (!bench.has_data) {
            r.skipped = "no ticks in the window";
        } else if (!run.skipped.empty()) {
            r.skipped = run.skipped;
        } else {
            const Pipeline& p = *run.pipeline;
            const OmsStats& st = p.oms().stats();
            r.filled = buy ? st.bought_qty : st.sold_qty;
            const Price notional = buy ? st.buy_notional : st.sell_notional;
            r.avg_px = r.filled > 0 ? (notional + r.filled / 2) / r.filled : 0;
            r.orders = st.orders;
            r.vs_vwap_bps = cost_bps(config_.side, r.avg_px, bench.vwap);
            r.vs_arrival_bps = cost_bps(config_.side, r.avg_px, bench.arrival_mid);
            r.risk_rejects = p.risk_refusals();
            r.held_intents = p.held_intents();
            r.anomalies = st.anomalies;
            r.late_fills = p.oms().late_fill_orders();
            r.cancels = st.cancels;
            r.cancelled_qty = st.cancelled_qty;
            r.fills = p.oms().fills();
        }
        results_[i].push_back(std::move(r));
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
    if (total_cancels > 0) {  // only with the order book: the touch model always fills in full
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

}  // namespace

void print_algo_results(const AlgoSession& s) {
    for (std::size_t i = 0; i < s.algos().size(); ++i) print_table(s.algos()[i], s.config(), s.results(i));

    std::size_t twap = s.algos().size(), vwap = s.algos().size();
    for (std::size_t i = 0; i < s.algos().size(); ++i) (s.algos()[i] == Algo::Twap ? twap : vwap) = i;
    if (twap < s.algos().size() && vwap < s.algos().size()) print_comparison(s.results(twap), s.results(vwap));
}

std::vector<std::string> write_algo_results(const AlgoSession& s, const std::string& dir) {
    std::vector<std::string> written;
    const AlgoConfig& c = s.config();

    const std::string days_path = dir + "/algo_days.csv";
    std::ofstream days(days_path);
    if (!days) throw std::runtime_error("cannot write " + days_path);
    days << "algo,date,side,parent_qty,filled_qty,orders,avg_px,mkt_vwap,arrival_mid,cost_vs_vwap_bps,"
            "cost_vs_arrival_bps,late_fill_orders\n";
    for (std::size_t i = 0; i < s.algos().size(); ++i) {
        for (const DayResult& r : s.results(i)) {
            if (!r.skipped.empty()) continue;
            char bps[64] = ",";  // no fills: no average price and no cost (empty fields)
            if (r.filled > 0) std::snprintf(bps, sizeof bps, "%.2f,%.2f", r.vs_vwap_bps, r.vs_arrival_bps);
            days << algo_slug(s.algos()[i]) << ',' << format_date(r.date) << ',' << to_string(c.side) << ','
                 << c.qty << ',' << r.filled << ',' << r.orders << ',' << (r.filled > 0 ? format_price(r.avg_px) : "")
                 << ','
                 << format_price(r.bench.vwap) << ',' << format_price(r.bench.arrival_mid) << ',' << bps << ','
                 << r.late_fills << '\n';
        }
    }
    written.push_back(days_path);

    for (std::size_t i = 0; i < s.algos().size(); ++i) {
        const std::string path = dir + "/fills_" + algo_slug(s.algos()[i]) + ".csv";
        std::ofstream out(path);
        if (!out) throw std::runtime_error("cannot write " + path);
        out << "date,ts_ns,order_id,side,qty,px\n";
        for (const DayResult& r : s.results(i)) {
            for (const Fill& f : r.fills) {
                out << format_date(r.date) << ',' << f.ts_ns << ',' << f.order_id << ',' << to_string(f.side) << ','
                    << f.qty << ',' << format_price(f.px) << '\n';
            }
        }
        written.push_back(path);
    }
    return written;
}

}  // namespace oms
