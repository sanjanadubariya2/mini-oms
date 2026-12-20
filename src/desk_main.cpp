// desk: the multi-instrument, multi-client execution desk (upgrade Phase 6).
//
// Builds a reproducible workload (one real RELIANCE day as instrument 1 unless --no-historical,
// plus N SYNTHETIC instruments), gives each instrument P parent orders from C client accounts,
// runs them through the desk (single-threaded, or sharded by instrument with a central risk
// thread) and reports throughput, latency, memory, queue occupancy, fairness between
// instruments and the risk / position accounting checks.

#include "cli.h"
#include "csv_loader.h"
#include "desk.h"
#include "synthetic_md.h"
#include "threading.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

using namespace oms;

namespace {

constexpr Price kHalfSpread = 5;  // as mini_oms: 0.05 each side of the bar close

struct Options {
    std::size_t   symbols = 10;
    std::size_t   messages = 200'000;
    int           skew = 1;
    std::uint64_t seed = 1;
    std::string   historical = "data/RELIANCE_1m.csv";
    bool          use_historical = true;
    std::uint32_t clients = 4;
    std::uint32_t parents_per_symbol = 2;
    Qty           qty = 1'000;
    Qty           max_child = 100;
    std::int32_t  slice_min = 10;
    DeskRunConfig run;
    bool          sharded_default_shards = true;
    DeskConfig    desk;
    AccountLimits account;
    std::string   csv;           // one summary row appended
    std::string   parents_csv;
    std::string   risk_log_csv;
    std::string   label;
    bool          quiet = false;
};

void usage() {
    std::printf(R"(usage: desk [options]
workload (instrument 1 = one REAL RELIANCE day unless --no-historical; the rest are SYNTHETIC):
  --symbols N            synthetic instruments (default 10)
  --messages N           synthetic updates over all synthetic instruments (default 200000)
  --skew 0|1             0 = equal rates, 1 = Zipf: instrument k gets rate ~ 1/k (default 1)
  --seed N               workload seed (default 1)
  --historical PATH      real minute bars for instrument 1 (default data/RELIANCE_1m.csv)
  --no-historical        synthetic instruments only
parents:
  --clients N            client accounts (default 4)
  --parents-per-symbol N parent orders per instrument, clients assigned round robin (default 2)
  --qty N                shares per parent (default 1000); --max-child N (default 100)
  --slice-min N          TWAP bucket in minutes (default 10)
threads:
  --threads st|mt        st = one thread (default); mt = shards by instrument + one risk thread
  --shards N             mt: shard threads (default 2)
  --wait spin|yield      idle wait (default yield)
  --pin LIST             cpus: shard 0..N-1, then the risk thread, e.g. 0,1,2
  --lockstep             mt: each shard waits for its risk decisions before the next packet
  --rate N               replay N packets per second of wall time (default 0 = as fast as possible)
  --request-ring N       mt: shard -> risk ring slots (default 1024)
market data:
  --loss-ppm N           channel packets lost, per million (default 0)
  --loss-seed N          (default 1)
  --snapshot-delay N     packets between a snapshot request and its delivery (default 64)
  --buffer N             updates buffered per recovering instrument (default 256)
  --max-attempts N       snapshot requests per recovery before STALE (default 3)
risk (per account, summed over its instruments):
  --account-gross-cr X   gross notional limit, Rs crore (default 50)
  --account-open N       open orders (default 1024)
  --account-rate N       approvals per second of market time (default off)
output:
  --csv PATH             append one summary row; --label TEXT names it
  --parents-csv PATH     per-parent results; --risk-log PATH account decision log
  --quiet                summary only
)");
}

Options parse(int argc, char** argv) {
    Options o;
    o.run.shards = 0;
    for (int i = 1; i < argc; ++i) {
        const std::string k = argv[i];
        auto val = [&]() -> std::string {
            if (i + 1 >= argc) throw std::invalid_argument(k + " needs a value");
            return argv[++i];
        };
        if (k == "--help" || k == "-h") {
            usage();
            std::exit(0);
        } else if (k == "--symbols") o.symbols = static_cast<std::size_t>(cli::integer(val(), k, 0, 100'000));
        else if (k == "--messages") o.messages = static_cast<std::size_t>(cli::integer(val(), k, 0, 1'000'000'000));
        else if (k == "--skew") o.skew = static_cast<int>(cli::integer(val(), k, 0, 1));
        else if (k == "--seed") o.seed = static_cast<std::uint64_t>(cli::integer(val(), k, 0, 1LL << 62));
        else if (k == "--historical") o.historical = val();
        else if (k == "--no-historical") o.use_historical = false;
        else if (k == "--clients") o.clients = static_cast<std::uint32_t>(cli::integer(val(), k, 1, 10'000));
        else if (k == "--parents-per-symbol") o.parents_per_symbol = static_cast<std::uint32_t>(cli::integer(val(), k, 0, 1'000));
        else if (k == "--qty") o.qty = cli::positive(val(), k);
        else if (k == "--max-child") o.max_child = cli::positive(val(), k);
        else if (k == "--slice-min") o.slice_min = static_cast<std::int32_t>(cli::integer(val(), k, 1, 375));
        else if (k == "--threads") {
            const std::string v = val();
            if (v == "st") o.run.threads = DeskThreads::Single;
            else if (v == "mt") o.run.threads = DeskThreads::Sharded;
            else throw std::invalid_argument("--threads needs st or mt");
        } else if (k == "--shards") o.run.shards = static_cast<std::uint32_t>(cli::integer(val(), k, 1, 64));
        else if (k == "--wait") {
            if (!parse_wait_policy(val(), o.run.wait) || o.run.wait == WaitPolicy::Block) {
                throw std::invalid_argument("--wait needs spin or yield");
            }
        } else if (k == "--pin") o.run.cpus = parse_cpu_list(val());
        else if (k == "--lockstep") o.run.lockstep = true;
        else if (k == "--rate") o.run.rate = static_cast<std::uint64_t>(cli::integer(val(), k, 0, 100'000'000));
        else if (k == "--request-ring") o.run.request_ring = static_cast<std::size_t>(cli::integer(val(), k, 1, 1 << 24));
        else if (k == "--loss-ppm") o.desk.loss_ppm = static_cast<std::uint32_t>(cli::integer(val(), k, 0, 1'000'000));
        else if (k == "--loss-seed") o.desk.loss_seed = static_cast<std::uint64_t>(cli::integer(val(), k, 0, 1LL << 62));
        else if (k == "--snapshot-delay") o.desk.snapshot_delay = static_cast<std::uint64_t>(cli::integer(val(), k, 0, 1'000'000'000));
        else if (k == "--buffer") o.desk.feed.buffer_capacity = static_cast<std::size_t>(cli::integer(val(), k, 1, 1 << 24));
        else if (k == "--max-attempts") o.desk.feed.max_attempts = static_cast<std::uint32_t>(cli::integer(val(), k, 1, 1'000));
        else if (k == "--account-gross-cr") o.account.max_gross_notional = cli::positive(val(), k) * 1'00'00'000 * kPaisePerRupee;
        else if (k == "--account-open") o.account.max_open_orders = cli::positive(val(), k);
        else if (k == "--account-rate") o.account.max_orders_per_window = cli::positive(val(), k);
        else if (k == "--csv") o.csv = val();
        else if (k == "--label") o.label = val();
        else if (k == "--parents-csv") o.parents_csv = val();
        else if (k == "--risk-log") o.risk_log_csv = val();
        else if (k == "--quiet") o.quiet = true;
        else throw std::invalid_argument("unknown option " + k + " (see --help)");
    }
    if (o.run.shards == 0) o.run.shards = o.run.threads == DeskThreads::Sharded ? 2 : 1;
    o.desk.record_md_delay = o.run.rate > 0;  // paced: how late each packet started, for fairness
    if (o.run.threads == DeskThreads::Single && o.run.shards != 1) throw std::invalid_argument("--shards needs --threads mt");
    if (o.run.lockstep && o.run.threads != DeskThreads::Sharded) throw std::invalid_argument("--lockstep needs --threads mt");
    return o;
}

struct Mem {
    long rss_kb = 0;
    long hwm_kb = 0;
};

Mem memory() {
    Mem m;
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line)) {
        if (line.rfind("VmRSS:", 0) == 0) m.rss_kb = std::atol(line.c_str() + 6);
        if (line.rfind("VmHWM:", 0) == 0) m.hwm_kb = std::atol(line.c_str() + 6);
    }
    return m;
}

struct Pct {
    std::size_t  n = 0;
    std::int64_t p50 = 0, p95 = 0, p99 = 0, max = 0;
};

Pct percentiles(std::vector<std::int64_t> v) {
    Pct p;
    p.n = v.size();
    if (v.empty()) return p;
    std::sort(v.begin(), v.end());
    auto at = [&](double q) { return v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))]; };
    p.p50 = at(0.50);
    p.p95 = at(0.95);
    p.p99 = at(0.99);
    p.max = v.back();
    return p;
}

double mb(long kb) { return static_cast<double>(kb) / 1024.0; }

std::string us(std::int64_t ns) {
    char b[32];
    std::snprintf(b, sizeof b, "%.1f", static_cast<double>(ns) / 1e3);
    return b;
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    try {
        o = parse(argc, argv);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "desk: %s\n", e.what());
        return 2;
    }
    try {
        const Mem mem0 = memory();

        // ---- workload
        UniverseConfig uc;
        uc.synthetic_symbols = o.symbols;
        uc.messages = o.symbols > 0 ? std::max(o.messages, o.symbols) : 0;
        uc.skew = o.skew;
        uc.seed = o.seed;
        if (o.use_historical) {
            uc.historical = first_full_day(bars_to_ticks(load_bars_csv(o.historical), kHalfSpread));
            if (uc.historical.empty()) throw std::runtime_error("no full trading day in " + o.historical);
        }
        const Workload w = make_workload(uc);
        const Mem mem1 = memory();

        // ---- desk and parents
        RiskLimits sym;
        sym.max_loss = kNoLimit;               // loss is limited per account
        sym.max_orders_per_window = kNoLimit;  // rate is limited per account
        Desk desk(w.master, o.desk, sym, o.run.shards);
        for (std::uint32_t c = 1; c <= o.clients; ++c) desk.add_account("client" + std::to_string(c), o.account);
        std::uint32_t rr = 0;
        for (const Instrument& in : w.master.all()) {
            for (std::uint32_t p = 0; p < o.parents_per_symbol; ++p) {
                ParentSpec s;
                s.client = rr++ % o.clients + 1;
                s.instrument = in.id;
                s.side = p % 2 == 0 ? Side::Buy : Side::Sell;
                s.qty = o.qty;
                s.max_child = o.max_child;
                s.slice_sec = o.slice_min * 60;
                desk.add_parent(s);
            }
        }
        const Mem mem2 = memory();

        // ---- run
        const DeskRunStats st = desk.run(w.stream, o.run);
        const Mem mem3 = memory();

        // ---- collect
        std::vector<std::int64_t> t2t, delay;
        std::uint64_t orders = 0, lost = 0;
        std::array<std::uint64_t, static_cast<std::size_t>(AccountResult::Count_)> refused{};
        SymbolFeedStats feed;
        std::uint64_t unknown = desk.shard(0).unknown_instrument();
        std::size_t stale_now = 0, recovering_now = 0;
        for (std::uint32_t s = 0; s < desk.shards(); ++s) {
            const DeskShard& sh = desk.shard(s);
            t2t.insert(t2t.end(), sh.t2t().begin(), sh.t2t().end());
            delay.insert(delay.end(), sh.md_delay().begin(), sh.md_delay().end());
            orders += sh.orders_sent();
            lost += sh.lost();
            for (std::size_t r = 0; r < refused.size(); ++r) refused[r] += sh.refusals(static_cast<AccountResult>(r));
            const SymbolFeedStats f = sh.feed().totals();
            feed.gaps += f.gaps;
            feed.recoveries += f.recoveries;
            feed.recovered += f.recovered;
            feed.retries += f.retries;
            feed.overflows += f.overflows;
            feed.stale_events += f.stale_events;
            feed.replayed += f.replayed;
            feed.max_buffered = std::max(feed.max_buffered, f.max_buffered);
            stale_now += sh.feed().count(SymPhase::Stale);
            recovering_now += sh.feed().count(SymPhase::Recovering);
        }
        const Pct lat = percentiles(t2t);
        const Pct dly = percentiles(delay);

        // Fairness: per-instrument mean tick-to-send; completion per parent (Jain's index).
        std::vector<std::int64_t> inst_mean;
        for (const Instrument& in : w.master.all()) {
            const InstrumentLoad& L = desk.shard((in.id - 1) % desk.shards()).load(in.id);
            if (L.orders >= 5) inst_mean.push_back(L.t2t_sum / static_cast<std::int64_t>(L.orders));
        }
        std::sort(inst_mean.begin(), inst_mean.end());
        double sx = 0, sxx = 0;
        std::size_t active = 0, complete = 0;
        Qty filled_total = 0, target_total = 0;
        for (std::uint32_t k = 0; k < desk.parents(); ++k) {
            const ParentResult r = desk.result(k);
            if (r.phase != ParentPhase::Active) continue;
            const double x = static_cast<double>(r.filled) / static_cast<double>(r.spec.qty);
            sx += x;
            sxx += x * x;
            ++active;
            complete += r.filled == r.spec.qty ? 1 : 0;
            filled_total += r.filled;
            target_total += r.spec.qty;
        }
        const double jain = sxx > 0 ? sx * sx / (static_cast<double>(active) * sxx) : 0.0;
        // Completion of the 10% busiest vs the 10% sparsest synthetic instruments.
        std::vector<std::pair<std::uint64_t, InstrumentId>> by_rate;
        for (const Instrument& in : w.master.all()) {
            if (in.origin == DataOrigin::Synthetic) by_rate.push_back({w.offered[in.id - 1], in.id});
        }
        std::sort(by_rate.begin(), by_rate.end());
        auto completion_of = [&](std::size_t from, std::size_t to) {
            Qty f = 0, q = 0;
            for (std::uint32_t k = 0; k < desk.parents(); ++k) {
                const ParentResult r = desk.result(k);
                for (std::size_t j = from; j < to; ++j) {
                    if (by_rate[j].second == r.spec.instrument) {
                        f += r.filled;
                        q += r.spec.qty;
                    }
                }
            }
            return q > 0 ? 100.0 * static_cast<double>(f) / static_cast<double>(q) : 0.0;
        };
        const std::size_t tenth = std::max<std::size_t>(1, by_rate.size() / 10);
        const double sparse_pct = by_rate.empty() ? 0.0 : completion_of(0, tenth);
        const double busy_pct = by_rate.empty() ? 0.0 : completion_of(by_rate.size() - tenth, by_rate.size());

        std::string why;
        const bool ok = desk.check_invariants(&why);
        const double wall_s = static_cast<double>(st.wall_ns) / 1e9;
        const double cpu_s = static_cast<double>(st.cpu_end.user_ns + st.cpu_end.sys_ns - st.cpu_start.user_ns -
                                                 st.cpu_start.sys_ns) / 1e9;
        const double pps = static_cast<double>(st.packets) / wall_s;

        // ---- report
        const char* mode = o.run.threads == DeskThreads::Single ? "st" : "mt";
        std::printf("== desk: %zu instruments (%zu historical, %zu SYNTHETIC), %zu updates (%zu historical, %zu synthetic), seed %llu, skew %d\n",
                    w.master.size(), w.master.count(DataOrigin::Historical), w.master.count(DataOrigin::Synthetic),
                    w.stream.size(), w.historical_updates, w.synthetic_updates,
                    static_cast<unsigned long long>(o.seed), o.skew);
        std::printf("   %u clients, %zu parents (%zu active), threads %s, shards %u%s, wait %s, rate %s\n", o.clients,
                    desk.parents(), active, mode, desk.shards(), o.run.lockstep ? " lockstep" : "",
                    to_string(o.run.wait), o.run.rate ? std::to_string(o.run.rate).c_str() : "unpaced");
        std::printf("== throughput: %.0f packets/s, %.0f orders/s, wall %.3f s, CPU %.3f s (%.2f cores)\n", pps,
                    static_cast<double>(orders) / wall_s, wall_s, cpu_s, cpu_s / wall_s);
        std::printf("== tick-to-send (us): n %zu  p50 %s  p95 %s  p99 %s  max %s\n", lat.n, us(lat.p50).c_str(),
                    us(lat.p95).c_str(), us(lat.p99).c_str(), us(lat.max).c_str());
        if (!delay.empty()) {
            std::printf("== packet start delay vs schedule (us): p50 %s  p99 %s  max %s\n", us(dly.p50).c_str(),
                        us(dly.p99).c_str(), us(dly.max).c_str());
        }
        if (!st.risk_queue_wait.empty()) {
            const Pct q = percentiles(st.risk_queue_wait);
            const Pct r = percentiles(st.reply_wait);
            std::printf("== risk queue wait (us): p50 %s p99 %s max %s | reply wait: p50 %s p99 %s max %s\n",
                        us(q.p50).c_str(), us(q.p99).c_str(), us(q.max).c_str(), us(r.p50).c_str(), us(r.p99).c_str(),
                        us(r.max).c_str());
            for (std::size_t s = 0; s < st.requests.size(); ++s) {
                std::printf("   shard %zu requests: high-water %llu / %zu, full %llu, pushes %llu | replies high-water %llu / %zu\n",
                            s, static_cast<unsigned long long>(st.requests[s].high_water), st.requests[s].capacity,
                            static_cast<unsigned long long>(st.requests[s].full_events),
                            static_cast<unsigned long long>(st.requests[s].pushes),
                            static_cast<unsigned long long>(st.replies[s].high_water), st.replies[s].capacity);
            }
            for (const auto& t : st.threads) {
                std::printf("   thread %-12s cpu %d%s  busy %.0f%%\n", t.name.c_str(), t.cpu, t.pinned ? " (pinned)" : "",
                            t.wall_ns > 0 ? 100.0 * static_cast<double>(t.cpu_ns) / static_cast<double>(t.wall_ns) : 0.0);
            }
        }
        std::printf("== memory (MB): start %.1f, workload +%.1f, desk set-up +%.1f, run +%.1f, peak %.1f\n",
                    mb(mem0.rss_kb), mb(mem1.rss_kb - mem0.rss_kb), mb(mem2.rss_kb - mem1.rss_kb),
                    mb(mem3.rss_kb - mem2.rss_kb), mb(mem3.hwm_kb));
        std::printf("== fairness: per-instrument mean tick-to-send (us) min %s median %s max %s over %zu instruments; "
                    "completion Jain %.3f; busiest 10%% %.1f%%, sparsest 10%% %.1f%%\n",
                    inst_mean.empty() ? "-" : us(inst_mean.front()).c_str(),
                    inst_mean.empty() ? "-" : us(inst_mean[inst_mean.size() / 2]).c_str(),
                    inst_mean.empty() ? "-" : us(inst_mean.back()).c_str(), inst_mean.size(), jain, busy_pct, sparse_pct);
        std::printf("== parents: filled %lld / %lld shares (%.1f%%), %zu of %zu complete, %llu orders\n",
                    static_cast<long long>(filled_total), static_cast<long long>(target_total),
                    target_total ? 100.0 * static_cast<double>(filled_total) / static_cast<double>(target_total) : 0.0,
                    complete, active, static_cast<unsigned long long>(orders));
        std::printf("== risk: %llu decisions;", static_cast<unsigned long long>(desk.risk().decisions()));
        for (std::size_t r = 1; r < refused.size(); ++r) {
            if (refused[r]) std::printf(" %s %llu", to_string(static_cast<AccountResult>(r)), static_cast<unsigned long long>(refused[r]));
        }
        for (std::size_t r = 1; r < static_cast<std::size_t>(RiskResult::Count_); ++r) {
            const std::uint64_t n = desk.risk().symbol_count(static_cast<RiskResult>(r));
            if (n) std::printf(" [symbol %s %llu]", to_string(static_cast<RiskResult>(r)), static_cast<unsigned long long>(n));
        }
        std::printf("\n");
        std::printf("== feed: lost %llu, symbol gaps %llu, recoveries %llu (done %llu, retries %llu, overflows %llu, stale %llu, replayed %llu, max buffered %llu), unknown ids %llu; now stale %zu, recovering %zu\n",
                    static_cast<unsigned long long>(lost), static_cast<unsigned long long>(feed.gaps),
                    static_cast<unsigned long long>(feed.recoveries), static_cast<unsigned long long>(feed.recovered),
                    static_cast<unsigned long long>(feed.retries), static_cast<unsigned long long>(feed.overflows),
                    static_cast<unsigned long long>(feed.stale_events), static_cast<unsigned long long>(feed.replayed),
                    static_cast<unsigned long long>(feed.max_buffered), static_cast<unsigned long long>(unknown),
                    stale_now, recovering_now);
        if (!o.quiet) {
            std::printf("== accounts (gross at approval never above its limit):\n");
            for (ClientId c = 1; c <= desk.risk().accounts(); ++c) {
                const AccountExposure& x = desk.risk().exposure(c);
                std::printf("   %-8s gross now Rs %s  peak Rs %s / limit Rs %s  open %lld (peak %lld)  P&L Rs %s%s\n",
                            desk.risk().name(c).c_str(), format_price(x.gross_notional).c_str(),
                            format_price(desk.risk().peak_gross(c)).c_str(),
                            format_price(desk.risk().limits(c).max_gross_notional).c_str(),
                            static_cast<long long>(x.open_orders), static_cast<long long>(desk.risk().peak_open(c)),
                            format_price(x.pnl).c_str(), desk.risk().killed(c) ? "  KILLED" : "");
            }
        }
        std::printf("== invariants: %s\n", ok ? "ok (ledger == OMS == risk for every client and instrument)" : why.c_str());

        if (!o.csv.empty()) {
            const bool fresh = !std::ifstream(o.csv).good();
            std::FILE* f = std::fopen(o.csv.c_str(), "a");
            if (!f) throw std::runtime_error("cannot write " + o.csv);
            if (fresh) {
                std::fprintf(f, "label,mode,shards,symbols,instruments,updates,parents,rate,wall_s,cpu_s,packets_per_s,orders,"
                                "t2t_p50_ns,t2t_p95_ns,t2t_p99_ns,t2t_max_ns,delay_p50_ns,delay_p99_ns,delay_max_ns,"
                                "risk_wait_p50_ns,risk_wait_p99_ns,req_high_water,req_full,rss_start_kb,rss_workload_kb,"
                                "rss_setup_kb,rss_end_kb,hwm_kb,inst_mean_min_ns,inst_mean_median_ns,inst_mean_max_ns,jain,"
                                "busy_pct,sparse_pct,filled_pct,refusals,invariants\n");
            }
            std::uint64_t hw = 0, full = 0, ref = 0;
            for (const auto& q : st.requests) {
                hw = std::max(hw, q.high_water);
                full += q.full_events;
            }
            for (std::size_t r = 1; r < refused.size(); ++r) ref += refused[r];
            const Pct q = percentiles(st.risk_queue_wait);
            std::fprintf(f, "%s,%s,%u,%zu,%zu,%zu,%zu,%llu,%.6f,%.6f,%.0f,%llu,%lld,%lld,%lld,%lld,%lld,%lld,%lld,%lld,%lld,%llu,%llu,%ld,%ld,%ld,%ld,%ld,%lld,%lld,%lld,%.4f,%.2f,%.2f,%.2f,%llu,%s\n",
                         o.label.c_str(), mode, desk.shards(), o.symbols, w.master.size(), w.stream.size(), desk.parents(),
                         static_cast<unsigned long long>(o.run.rate), wall_s, cpu_s, pps,
                         static_cast<unsigned long long>(orders), static_cast<long long>(lat.p50),
                         static_cast<long long>(lat.p95), static_cast<long long>(lat.p99), static_cast<long long>(lat.max),
                         static_cast<long long>(dly.p50), static_cast<long long>(dly.p99), static_cast<long long>(dly.max),
                         static_cast<long long>(q.p50), static_cast<long long>(q.p99), static_cast<unsigned long long>(hw),
                         static_cast<unsigned long long>(full), mem0.rss_kb, mem1.rss_kb, mem2.rss_kb, mem3.rss_kb,
                         mem3.hwm_kb, static_cast<long long>(inst_mean.empty() ? 0 : inst_mean.front()),
                         static_cast<long long>(inst_mean.empty() ? 0 : inst_mean[inst_mean.size() / 2]),
                         static_cast<long long>(inst_mean.empty() ? 0 : inst_mean.back()), jain, busy_pct, sparse_pct,
                         target_total ? 100.0 * static_cast<double>(filled_total) / static_cast<double>(target_total) : 0.0,
                         static_cast<unsigned long long>(ref), ok ? "ok" : "FAIL");
            std::fclose(f);
        }
        if (!o.parents_csv.empty()) {
            std::FILE* f = std::fopen(o.parents_csv.c_str(), "w");
            if (!f) throw std::runtime_error("cannot write " + o.parents_csv);
            std::fprintf(f, "parent,client,instrument,symbol,origin,side,qty,filled,avg_px,orders,intents,refusals,phase\n");
            for (std::uint32_t k = 0; k < desk.parents(); ++k) {
                const ParentResult r = desk.result(k);
                const Instrument& in = w.master.at(r.spec.instrument);
                std::fprintf(f, "%u,%u,%u,%s,%s,%s,%lld,%lld,%s,%llu,%llu,%llu,%s\n", k, r.spec.client, in.id,
                             in.symbol.c_str(), to_string(in.origin), to_string(r.spec.side),
                             static_cast<long long>(r.spec.qty), static_cast<long long>(r.filled),
                             format_price(r.avg_px()).c_str(), static_cast<unsigned long long>(r.orders),
                             static_cast<unsigned long long>(r.intents), static_cast<unsigned long long>(r.refusals),
                             r.phase == ParentPhase::Active ? "active" : to_string(r.registration));
            }
            std::fclose(f);
        }
        if (!o.risk_log_csv.empty() && !desk.risk().write_log_csv(o.risk_log_csv)) {
            throw std::runtime_error("cannot write " + o.risk_log_csv);
        }
        return ok ? 0 : 1;
    } catch (const std::exception& e) {
        std::fprintf(stderr, "desk: %s\n", e.what());
        return 1;
    }
}
