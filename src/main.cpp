// mini_oms: replay historical data through the five-box pipeline.
//
//   ./build/mini_oms                       TWAP and VWAP, buy 5000/day, 09:30-15:00, every day
//   ./build/mini_oms --algo twap --side sell --qty 2000 --start 10:00 --end 14:00
//   ./build/mini_oms --algo periodic       the Phase 2 placeholder over the whole file
//
// Each day is its own experiment: a fresh pipeline (flat position, empty OMS)
// executes the parent order in the window, then the result is compared with
// what the market did in that same window.

#include "analytics.h"
#include "csv_loader.h"
#include "pipeline.h"
#include "strategy.h"
#include "time_util.h"
#include "types.h"

#include <cstdio>
#include <exception>
#include <filesystem>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

using namespace oms;

constexpr Price kHalfSpread = 5;  // synthetic spread: 0.05 each side of close

// ---- command line -----------------------------------------------------------

struct Options {
    std::string  data      = "data/RELIANCE_1m.csv";
    std::string  algo      = "both";
    Side         side      = Side::Buy;
    Qty          qty       = 5'000;
    std::int32_t start_sec = 9 * 3600 + 30 * 60;
    std::int32_t end_sec   = 15 * 3600;
    std::int32_t slice_sec = 5 * 60;
    Qty          max_child = 500;
    std::size_t  lookback  = 5;
};

constexpr const char* kUsage = R"(usage: mini_oms [options]
  --data PATH        bars CSV (default data/RELIANCE_1m.csv)
  --algo NAME        both | twap | vwap | periodic (default both)
  --side SIDE        buy | sell (default buy)
  --qty N            parent order size in shares, per day (default 5000)
  --start HH:MM      window start, IST (default 09:30)
  --end HH:MM        window end, IST (default 15:00)
  --slice-min N      bucket length in minutes (default 5)
  --max-child N      largest child order in shares (default 500)
  --lookback N       days of history for the VWAP volume profile (default 5)
)";

long long parse_positive(const std::string& s, const std::string& what) {
    std::size_t used = 0;
    long long v = 0;
    try {
        v = std::stoll(s, &used);
    } catch (const std::exception&) {
        used = 0;
    }
    if (used != s.size() || v <= 0) throw std::invalid_argument(what + " needs a positive integer, got '" + s + "'");
    return v;
}

// Returns nullopt when --help was printed.
std::optional<Options> parse_args(int argc, char** argv) {
    Options o;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (key == "-h" || key == "--help") {
            std::fputs(kUsage, stdout);
            return std::nullopt;
        }
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + key);
        const std::string val = argv[++i];

        if (key == "--data") {
            o.data = val;
        } else if (key == "--algo") {
            if (val != "both" && val != "twap" && val != "vwap" && val != "periodic") {
                throw std::invalid_argument("--algo must be both, twap, vwap or periodic");
            }
            o.algo = val;
        } else if (key == "--side") {
            if (val != "buy" && val != "sell") throw std::invalid_argument("--side must be buy or sell");
            o.side = val == "buy" ? Side::Buy : Side::Sell;
        } else if (key == "--qty") {
            o.qty = parse_positive(val, key);
        } else if (key == "--start") {
            o.start_sec = parse_hhmm(val);
        } else if (key == "--end") {
            o.end_sec = parse_hhmm(val);
        } else if (key == "--slice-min") {
            o.slice_sec = static_cast<std::int32_t>(parse_positive(val, key) * 60);
        } else if (key == "--max-child") {
            o.max_child = parse_positive(val, key);
        } else if (key == "--lookback") {
            o.lookback = static_cast<std::size_t>(parse_positive(val, key));
        } else {
            throw std::invalid_argument("unknown option " + key + " (try --help)");
        }
    }
    if (o.end_sec <= o.start_sec) throw std::invalid_argument("--end must be after --start");
    return o;
}

std::string rupees(Price p) { return "Rs " + format_price(p); }

// ---- periodic: the Phase 2 placeholder, kept as a regression check ---------

int run_periodic(const std::vector<Tick>& ticks, const std::string& path) {
    RiskLimits l;
    l.max_order_qty = 100;
    l.max_order_notional = 2'00'000 * kPaisePerRupee;  // Rs 2 lakh
    l.max_position = 400;
    l.max_loss = 10'000 * kPaisePerRupee;              // Rs 10,000

    PeriodicStrategy strategy(Side::Buy, 50, 10);  // 10 shares every 50 ticks
    Pipeline p(strategy, l);
    p.run(ticks);

    const MarketState& m = p.feed().state();
    const PositionView pos = p.oms().view(m.last);
    const OmsStats& st = p.oms().stats();
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };

    std::printf("== market   %s\n", path.c_str());
    std::printf("ticks        %zu replayed, %llu applied, %llu gaps, %llu stale, %llu bad\n", ticks.size(),
                u(p.feed().applied()), u(p.feed().gaps()), u(p.feed().stale()), u(p.feed().bad()));
    std::printf("last price   %s   market VWAP %s\n", rupees(m.last).c_str(), rupees(m.vwap()).c_str());

    std::printf("\n== strategy -> risk\n");
    std::printf("intents      %llu\n", u(p.intents()));
    for (int i = 0; i < static_cast<int>(RiskResult::Count_); ++i) {
        const auto r = static_cast<RiskResult>(i);
        if (p.risk().count(r) > 0) std::printf("  %-20s %llu\n", to_string(r), u(p.risk().count(r)));
    }
    std::printf("kill switch  %s\n",
                p.risk().killed() ? ("TRIPPED at " + format_ist(p.kill_ts())).c_str() : "not tripped");

    std::printf("\n== execution -> exchange -> OMS\n");
    std::printf("orders %llu  acks %llu  fills %llu  rejects %llu  anomalies %llu  still open %zu\n", u(st.orders),
                u(st.acks), u(st.fills), u(st.rejects), u(st.anomalies), p.oms().open_orders());

    std::printf("\n== position (marked at last price)\n");
    std::printf("position     %lld shares @ avg %s\n", static_cast<long long>(pos.position), rupees(pos.avg_px).c_str());
    std::printf("realized     %s\n", rupees(pos.realized_pnl).c_str());
    std::printf("unrealized   %s\n", rupees(pos.unrealized_pnl).c_str());
    std::printf("total P&L    %s\n", rupees(pos.total_pnl()).c_str());

    if (st.bought_qty > 0) {
        const Price avg_buy = (st.buy_notional + st.bought_qty / 2) / st.bought_qty;
        std::printf("avg buy      %s vs market VWAP %s  ->  %+.1f bps (positive = paid more)\n",
                    rupees(avg_buy).c_str(), rupees(m.vwap()).c_str(), cost_bps(Side::Buy, avg_buy, m.vwap()));
    }

    p.oms().write_fills_csv("results/fills.csv");
    std::printf("\nfills written to results/fills.csv\n");
    return 0;
}

// ---- TWAP / VWAP ------------------------------------------------------------

enum class Algo { Twap, Vwap };
const char* algo_name(Algo a) { return a == Algo::Twap ? "TWAP" : "VWAP"; }
const char* algo_slug(Algo a) { return a == Algo::Twap ? "twap" : "vwap"; }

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
    std::uint64_t     anomalies    = 0;
    std::vector<Fill> fills;
};

RiskLimits algo_limits(const Options& o) {
    RiskLimits l;
    l.max_order_qty = o.max_child;
    l.max_order_notional = 50'00'000 * kPaisePerRupee;  // Rs 50 lakh per child
    l.max_position = o.qty;                             // never more than the parent order
    l.max_loss = 10'00'000 * kPaisePerRupee;            // Rs 10 lakh: an execution algo shouldn't
                                                        // stop just because the market moved
    return l;
}

DayResult run_day(Algo algo, const Options& o, const std::vector<std::vector<Tick>>& days, std::size_t d) {
    DayResult r;
    r.date = ist_date(days[d].front().ts_ns);
    r.bench = window_benchmark(days[d], o.start_sec, o.end_sec);
    if (!r.bench.has_data) {
        r.skipped = "no ticks in the window";
        return r;
    }

    // Bucket weights: equal for TWAP, previous days' volume for VWAP.
    const std::size_t n = bucket_count(o.start_sec, o.end_sec, o.slice_sec);
    std::vector<Qty> weights(n, algo == Algo::Twap ? 1 : 0);
    if (algo == Algo::Vwap) {
        const std::size_t first = d > o.lookback ? d - o.lookback : 0;
        Qty total = 0;
        for (std::size_t h = first; h < d; ++h) {
            const std::vector<Qty> v = bucket_volumes(days[h], o.start_sec, o.end_sec, o.slice_sec);
            for (std::size_t i = 0; i < n; ++i) {
                weights[i] += v[i];
                total += v[i];
            }
        }
        if (total == 0) {
            r.skipped = "no earlier days to build a volume profile from";
            return r;
        }
    }

    ScheduleStrategy strategy(o.side, build_schedule(o.qty, o.start_sec, o.slice_sec, weights), o.end_sec,
                              o.max_child);
    Pipeline p(strategy, algo_limits(o));
    p.run(days[d]);

    const OmsStats& st = p.oms().stats();
    const bool buy = o.side == Side::Buy;
    r.filled = buy ? st.bought_qty : st.sold_qty;
    const Price notional = buy ? st.buy_notional : st.sell_notional;
    r.avg_px = r.filled > 0 ? (notional + r.filled / 2) / r.filled : 0;
    r.orders = st.orders;
    r.vs_vwap_bps = cost_bps(o.side, r.avg_px, r.bench.vwap);
    r.vs_arrival_bps = cost_bps(o.side, r.avg_px, r.bench.arrival_mid);
    r.risk_rejects = p.intents() - p.risk().count(RiskResult::Pass);
    r.anomalies = st.anomalies;
    r.fills = p.oms().fills();
    return r;
}

void print_table(Algo algo, const Options& o, const std::vector<DayResult>& rows) {
    std::printf("\n== %s  %s %lld shares/day  %s-%s IST  %d-min buckets  max child %lld\n", algo_name(algo),
                to_string(o.side), static_cast<long long>(o.qty), format_hhmm(o.start_sec).c_str(),
                format_hhmm(o.end_sec).c_str(), o.slice_sec / 60, static_cast<long long>(o.max_child));
    std::printf("%-10s  %11s  %6s  %9s  %9s  %9s  %10s  %10s\n", "date", "filled", "orders", "avg px", "mkt VWAP",
                "arrival", "vs VWAP", "vs arrival");

    double sum_vwap = 0, sum_arrival = 0;
    int counted = 0;
    for (const DayResult& r : rows) {
        const std::string date = format_date(r.date);
        if (!r.skipped.empty()) {
            std::printf("%-10s  skipped: %s\n", date.c_str(), r.skipped.c_str());
            continue;
        }
        const std::string filled = std::to_string(r.filled) + "/" + std::to_string(o.qty);
        std::printf("%-10s  %11s  %6llu  %9s  %9s  %9s  %+7.1f bp  %+7.1f bp\n", date.c_str(), filled.c_str(),
                    static_cast<unsigned long long>(r.orders), format_price(r.avg_px).c_str(),
                    format_price(r.bench.vwap).c_str(), format_price(r.bench.arrival_mid).c_str(), r.vs_vwap_bps,
                    r.vs_arrival_bps);
        if (r.risk_rejects > 0 || r.anomalies > 0) {
            std::printf("%-10s  ^ %llu risk rejects, %llu OMS anomalies\n", "",
                        static_cast<unsigned long long>(r.risk_rejects), static_cast<unsigned long long>(r.anomalies));
        }
        sum_vwap += r.vs_vwap_bps;
        sum_arrival += r.vs_arrival_bps;
        ++counted;
    }
    if (counted > 0) {
        std::printf("%-10s  %11s  %6s  %9s  %9s  %9s  %+7.1f bp  %+7.1f bp\n", "mean", "", "", "", "", "",
                    sum_vwap / counted, sum_arrival / counted);
    }
}

void write_fills(Algo algo, const std::vector<DayResult>& rows) {
    const std::string path = std::string("results/fills_") + algo_slug(algo) + ".csv";
    std::ofstream out(path);
    if (!out) throw std::runtime_error("cannot write " + path);
    out << "date,ts_ns,order_id,side,qty,px\n";
    for (const DayResult& r : rows) {
        for (const Fill& f : r.fills) {
            out << format_date(r.date) << ',' << f.ts_ns << ',' << f.order_id << ',' << to_string(f.side) << ','
                << f.qty << ',' << format_price(f.px) << '\n';
        }
    }
}

void write_day_summary(const Options& o, const std::vector<std::pair<Algo, std::vector<DayResult>>>& runs) {
    std::ofstream out("results/algo_days.csv");
    if (!out) throw std::runtime_error("cannot write results/algo_days.csv");
    out << "algo,date,side,parent_qty,filled_qty,orders,avg_px,mkt_vwap,arrival_mid,cost_vs_vwap_bps,"
           "cost_vs_arrival_bps\n";
    for (const auto& [algo, rows] : runs) {
        for (const DayResult& r : rows) {
            if (!r.skipped.empty()) continue;
            char bps[64];
            std::snprintf(bps, sizeof bps, "%.2f,%.2f", r.vs_vwap_bps, r.vs_arrival_bps);
            out << algo_slug(algo) << ',' << format_date(r.date) << ',' << to_string(o.side) << ',' << o.qty << ','
                << r.filled << ',' << r.orders << ',' << format_price(r.avg_px) << ',' << format_price(r.bench.vwap)
                << ',' << format_price(r.bench.arrival_mid) << ',' << bps << '\n';
        }
    }
}

// Mean cost vs market VWAP of both algos, over the days where both ran.
void print_comparison(const std::vector<DayResult>& twap, const std::vector<DayResult>& vwap) {
    double t = 0, v = 0;
    int n = 0;
    for (const DayResult& a : twap) {
        for (const DayResult& b : vwap) {
            if (a.date == b.date && a.skipped.empty() && b.skipped.empty()) {
                t += a.vs_vwap_bps;
                v += b.vs_vwap_bps;
                ++n;
            }
        }
    }
    if (n == 0) return;
    std::printf("\n== TWAP vs VWAP on the %d day(s) both ran (cost vs market VWAP, lower is better)\n", n);
    std::printf("TWAP %+.1f bp   VWAP %+.1f bp\n", t / n, v / n);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::optional<Options> opts = parse_args(argc, argv);
        if (!opts) return 0;
        const Options& o = *opts;

        const std::vector<Tick> ticks = bars_to_ticks(load_bars_csv(o.data), kHalfSpread);
        if (ticks.empty()) throw std::runtime_error(o.data + " has no data rows");
        std::filesystem::create_directories("results");

        if (o.algo == "periodic") return run_periodic(ticks, o.data);

        const auto days = split_by_day(ticks);
        std::printf("data  %s: %zu ticks over %zu day(s), %s to %s\n", o.data.c_str(), ticks.size(), days.size(),
                    format_date(ist_date(ticks.front().ts_ns)).c_str(), format_date(ist_date(ticks.back().ts_ns)).c_str());

        std::vector<Algo> algos;
        if (o.algo == "both" || o.algo == "twap") algos.push_back(Algo::Twap);
        if (o.algo == "both" || o.algo == "vwap") algos.push_back(Algo::Vwap);

        std::vector<std::pair<Algo, std::vector<DayResult>>> runs;
        for (const Algo algo : algos) {
            std::vector<DayResult> rows;
            for (std::size_t d = 0; d < days.size(); ++d) rows.push_back(run_day(algo, o, days, d));
            print_table(algo, o, rows);
            write_fills(algo, rows);
            runs.emplace_back(algo, std::move(rows));
        }
        if (runs.size() == 2) print_comparison(runs[0].second, runs[1].second);

        write_day_summary(o, runs);
        std::printf("\nwritten: results/algo_days.csv");
        for (const auto& run : runs) std::printf(", results/fills_%s.csv", algo_slug(run.first));
        std::printf("\n");
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return 0;
}
