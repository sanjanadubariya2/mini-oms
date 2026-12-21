// mini_oms: the trading side.
//
//   ./build/mini_oms                  CSV file in, orders filled in-process
//   ./build/mini_oms --feed udp       market data over UDP from ./build/exchange,
//                                     orders over TCP to it (start this first,
//                                     then ./build/exchange in another terminal)
//   ./build/mini_oms --algo periodic  the Phase 2 placeholder strategy
//   ./build/mini_oms --latency        also time every stage of the hot path
//   ./build/mini_oms --threads mt     the same work on five threads (upgrade Phase 5)

#include "cli.h"
#include "clock.h"
#include "csv_loader.h"
#include "delayed_gateway.h"
#include "exchange_sim.h"
#include "journal.h"
#include "latency.h"
#include "md_receiver.h"
#include "pipeline.h"
#include "session.h"
#include "threaded_session.h"
#include "threading.h"
#include "tcp_gateway.h"
#include "time_util.h"
#include "types.h"

#include <algorithm>
#include <cstdio>
#include <ctime>
#include <exception>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <unistd.h>

namespace {

using namespace oms;


// ---- command line -----------------------------------------------------------

struct Options {
    std::string   feed     = "file";
    std::string   data     = "data/RELIANCE_1m.csv";
    BarStamp      bar_stamp = BarStamp::Open;  // Phase 7: close = stamp each bar when it ends (no look-ahead)
    std::uint16_t port_a   = 30001;
    std::uint16_t port_b   = 0;  // 0 = single line
    int           wait_sec = 60;
    std::string   orders   = "auto";  // sim | tcp; auto = tcp with --feed udp, sim with --feed file
    std::uint16_t order_port = 31001;
    std::string   order_session = "logon";  // logon (Phase 3 session layer) | anonymous
    int           heartbeat_ms  = 500;
    std::string   mcast_a, mcast_b;
    std::string   mcast_iface   = "127.0.0.1";
    std::uint16_t recovery_port = 0;        // 0 = no market-data recovery (holes are skipped)
    std::string   journal_dir;              // empty = no journal
    std::string   replay_journal;           // print the OMS rebuilt from this journal and exit
    // Phase 4: risk
    std::string   risk_log;                 // CSV of every risk decision; empty = none
    std::string   risk_state;               // kill-switch state file; empty = in memory only
    std::string   reset_kill;               // with risk_state: reset the kill switch with this reason, exit
    std::string   trip_kill;                // with risk_state: trip the kill switch (manual), exit
    std::int64_t  max_open_orders = -1;     // -1 = keep the default
    std::int64_t  max_orders_per_sec = -1;
    std::int64_t  collar_bps = -1;
    std::int64_t  max_loss_rupees = -1;
    std::string   algo     = "both";
    AlgoConfig    algo_cfg;
    bool          latency  = false;
    std::string   latency_samples;          // Phase 8: every latency sample to this CSV
    std::int64_t  order_delay_ticks = 0;    // Phase 8: modelled order latency, in ticks (bars)
    SpreadModel   spread;                   // Phase 8: half spread 5 paise, constant = the old model
    FillModel     fill_model = FillModel::Book;  // in-process exchange model (--orders sim)
    BookConfig    book;
    // Phase 5: threads and measurement
    std::string      threads = "st";         // st: one thread (the baseline) | mt: five stage threads
    WaitPolicy       wait = WaitPolicy::Yield;
    std::vector<int> cpus;                   // mt: md, feed, strategy, oms, gateway
    std::size_t      queue_cap = 1'024;
    bool             lockstep = false;
    std::int64_t     pace_tps = 0;           // file feed: ticks per second, 0 = as fast as possible
    bool             pace_spin = false;      // --pace-wait spin: busy-wait between paced ticks
    bool             rx_spin = false;        // --rx-wait spin: busy-poll the UDP sockets (single-threaded)
    int              repeat = 1;             // file feed: replay the file this many times (7 days apart)
    bool             perf = false;           // print throughput and CPU use
};

constexpr const char* kUsage = R"(usage: mini_oms [options]
market data:
  --feed SRC         file | udp (default file)
  --data PATH        bars CSV for --feed file (default data/RELIANCE_1m.csv)
  --half-spread N    synthetic half spread in paise around each bar's close (default 5; a MODEL)
  --spread-range-pct N  half spread = N % of half the bar's high-low range, at least --half-spread
                     (default 0 = constant)
  --bar-stamp S      open | close: stamp each 1-minute bar at its start (default, the CSV's
                     time) or at its end, when its close and volume are known (no look-ahead)
  --port-a N         UDP port of line A for --feed udp (default 30001)
  --port-b N         UDP port of line B, 0 = no line B (default 0)
  --wait-sec N       give up if no UDP data arrives in N seconds (default 60)
  --rx-wait W        poll (default: sleep in poll() until a packet or timer) or spin (once
                     data flows, poll() with a zero timeout: one core at 100%; --threads st)
  --mcast-a GROUP    receive line A from this multicast group (with --port-a)
  --mcast-b GROUP    receive line B from this multicast group (with --port-b)
  --mcast-iface IP   interface to join on (default 127.0.0.1)
  --recovery-port N  recover lost ticks from the exchange's TCP recovery service
                     (retransmission, then snapshot; stale data stops trading).
                     0 = off: holes are skipped after the A/B wait (default 0)
orders:
  --orders WHERE     sim (fill in-process) | tcp (send to the exchange)
                     (default: tcp with --feed udp, sim with --feed file)
  --order-port N     exchange order-entry TCP port (default 31001)
  --order-session S  logon: session layer with heartbeats, reconnect, replay and
                     reconciliation (default) | anonymous: the pre-Phase 3 protocol
  --heartbeat-ms N   order-session heartbeat interval, 0 = none (default 500)
  --journal DIR      write an order event journal per pipeline into DIR (use a Linux
                     filesystem: on /mnt/c each record costs ~0.5 ms instead of ~1 us)
  --replay-journal F rebuild an OMS from journal F, print it, and exit
strategy:
  --algo NAME        both | all | periodic | a comma list of twap, vwap, pov, iceberg, passive
                     (default both = twap,vwap; all = the five; Phase 7 algos: --threads st only)
  --side SIDE        buy | sell (default buy)
  --qty N            parent order size in shares, per day (default 5000)
  --start HH:MM      window start, IST (default 09:30)
  --end HH:MM        window end, IST (default 15:00)
  --slice-min N      bucket length in minutes (default 5)
  --max-child N      largest child order in shares (default 500)
  --lookback N       days of history for the VWAP volume profile, 0 = all (default 5)
  --profile M        VWAP profile: sum (default: total volume per bucket) | median (median daily
                     share per bucket) | capped (mean daily share, each capped at --profile-cap-pct
                     of the bucket's median, default 200)
  --blend-pct N      VWAP: mix N % of a flat TWAP profile into the volume profile (default 0)
execution algos (upgrade Phase 7; window, --qty and --max-child as above):
  --urgency U        low | medium | high (default medium); what it changes is per algo (README)
  --limit PX         parent limit price in rupees, e.g. 1320.50: never buy above / sell below
  --pov-rate-bps N   POV target share of all volume in the window, basis points (default 10 = 0.1%);
                     0 = calibrate each day: parent / (median window volume of earlier days + parent)
  --pov-max-rate-bps N  POV rate in the final window at medium/high urgency (default 30)
  --pov-min-child N  POV: no child smaller than this, except the last (default 1)
  --catchup-min N    final window for POV and passive, minutes (default 30)
  --tape-includes-own 0|1  POV: the tape contains our own fills, take them off (default 0: the
                     replayed history does not contain the simulator's fills)
  --display N        iceberg visible quantity per child (default 200, at most --max-child)
  --iceberg-reprice-ticks N  re-peg a resting iceberg child N ticks away, 0 = never (default 0)
  --passive-offset-ticks N   passive child N ticks behind our own touch (default 0 = join it)
  --passive-reprice-ticks N  re-price it once the touch is N ticks away (default 2)
  --metrics 0|1      print the strategy comparison and write algo_metrics.csv also for TWAP/VWAP
risk (each pipeline is one account; limits per pipeline):
  --max-open-orders N     live orders at once (default 64)
  --max-orders-per-sec N  new orders + replaces per second of market time (default 100)
  --collar-bps N          order price within N bps of the last trade (default 500)
  --max-loss RUPEES       kill switch when P&L <= -RUPEES (default 10 lakh; periodic 10,000)
  --risk-log FILE         append every risk decision (pass and refusal) to FILE (CSV)
  --risk-state FILE       keep the kill switch in FILE: a trip survives restarts
  --trip-kill-switch WHY  with --risk-state: trip it by hand and exit
  --reset-kill-switch WHY with --risk-state: reset it (needs a reason) and exit
measurement:
  --latency-samples F  with --latency: also write every sample to F (stage,ns), for charts
  --order-delay-ticks N  MODELLED order latency: every request reaches the in-process exchange
                     N ticks (bars) later (default 0; --orders sim --threads st only)
  --latency          time every stage of the hot path; prints p50/p95/p99/max and
                     writes results/latency.csv (off by default: no clock reads)
  --perf             print throughput (ticks/s) and CPU use (cores) of the run
  --pace-tps N       file feed: release N ticks per second; latency starts at each
                     tick's scheduled time (default 0 = as fast as possible)
  --pace-wait W      between paced ticks: sleep (default: nanosleep, then spin the last
                     ~100 us) or spin (busy-wait the whole gap, one core at 100%)
  --repeat N         file feed: replay the file N times, each copy 7 days later
                     (synthetic, for benchmarks; default 1)
threads (upgrade Phase 5; TWAP/VWAP only):
  --threads MODE     st: one thread, the baseline (default) | mt: five threads
                     (md receive, feed, strategy, risk+OMS, gateway) joined by SPSC rings
  --wait POLICY      mt: what an idle thread does: spin | yield (default) | block
  --cpus LIST        mt: pin md,feed,strategy,oms,gateway to these CPUs (-1 = any)
  --queue-cap N      mt: capacity of every ring (rounded up to a power of 2; default 1024)
  --lockstep         mt, in-process orders: the feed waits until the OMS has finished
                     each tick; reproduces the single-threaded results exactly
)";

// Returns nullopt when --help was printed.
std::optional<Options> parse_args(int argc, char** argv) {
    Options o;
    AlgoConfig& a = o.algo_cfg;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (key == "-h" || key == "--help") {
            std::fputs(kUsage, stdout);
            std::fputs(cli::kBookUsage, stdout);
            std::fputs("                     (with --orders tcp the exchange's own --fill-model applies)\n", stdout);
            return std::nullopt;
        }
        if (key == "--latency") {  // a flag: takes no value
            o.latency = true;
            continue;
        }
        if (key == "--lockstep") {
            o.lockstep = true;
            continue;
        }
        if (key == "--perf") {
            o.perf = true;
            continue;
        }
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + key);
        const std::string val = argv[++i];

        if (cli::book_option(key, val, o.fill_model, o.book)) continue;
        if (key == "--feed") {
            if (val != "file" && val != "udp") throw std::invalid_argument("--feed must be file or udp");
            o.feed = val;
        } else if (key == "--data") {
            o.data = val;
        } else if (key == "--bar-stamp") {
            o.bar_stamp = parse_bar_stamp(val);
        } else if (key == "--half-spread") {
            o.spread.half_spread = cli::integer(val, key, 0, 100'000);
        } else if (key == "--spread-range-pct") {
            o.spread.range_pct = cli::integer(val, key, 0, 1'000);
        } else if (key == "--order-delay-ticks") {
            o.order_delay_ticks = cli::integer(val, key, 0, 1'000);
        } else if (key == "--latency-samples") {
            o.latency_samples = val;
        } else if (key == "--port-a") {
            o.port_a = cli::port(val, key);
        } else if (key == "--port-b") {
            o.port_b = cli::port(val, key, true);
        } else if (key == "--wait-sec") {
            o.wait_sec = static_cast<int>(cli::integer(val, key, 1, 3'600));
        } else if (key == "--orders") {
            if (val != "sim" && val != "tcp") throw std::invalid_argument("--orders must be sim or tcp");
            o.orders = val;
        } else if (key == "--order-port") {
            o.order_port = cli::port(val, key);
        } else if (key == "--order-session") {
            if (val != "logon" && val != "anonymous") throw std::invalid_argument("--order-session must be logon or anonymous");
            o.order_session = val;
        } else if (key == "--heartbeat-ms") {
            o.heartbeat_ms = static_cast<int>(cli::integer(val, key, 0, 60'000));
        } else if (key == "--mcast-a") {
            o.mcast_a = val;
        } else if (key == "--mcast-b") {
            o.mcast_b = val;
        } else if (key == "--mcast-iface") {
            o.mcast_iface = val;
        } else if (key == "--recovery-port") {
            o.recovery_port = cli::port(val, key, true);
        } else if (key == "--journal") {
            o.journal_dir = val;
        } else if (key == "--replay-journal") {
            o.replay_journal = val;
        } else if (key == "--risk-log") {
            o.risk_log = val;
        } else if (key == "--risk-state") {
            o.risk_state = val;
        } else if (key == "--reset-kill-switch" || key == "--trip-kill-switch") {
            // An operator action is recorded with its reason: an empty one is refused, never ignored.
            if (val.find_first_not_of(" \t") == std::string::npos) throw std::invalid_argument(key + " needs a reason");
            (key == "--reset-kill-switch" ? o.reset_kill : o.trip_kill) = val;
        } else if (key == "--max-open-orders") {
            o.max_open_orders = cli::integer(val, key, 0, 1'000'000);
        } else if (key == "--max-orders-per-sec") {
            o.max_orders_per_sec = cli::integer(val, key, 0, 1'000'000);
        } else if (key == "--collar-bps") {
            o.collar_bps = cli::integer(val, key, 0, 1'000'000);
        } else if (key == "--max-loss") {
            o.max_loss_rupees = cli::integer(val, key, 0, 1'000'000'000'000LL);
        } else if (key == "--algo") {
            if (val != "both" && val != "periodic" && val != "all") {
                std::size_t from = 0;  // a comma list of algos: each must parse
                while (from <= val.size()) {
                    const std::size_t comma = std::min(val.find(',', from), val.size());
                    parse_algo(val.substr(from, comma - from));
                    from = comma + 1;
                }
            }
            o.algo = val;
        } else if (key == "--urgency") {
            a.urgency = parse_urgency(val);
        } else if (key == "--limit") {
            a.limit_px = parse_price(val);
        } else if (key == "--pov-rate-bps") {
            a.pov.rate_bps = cli::integer(val, key, 0, 9'999);  // 0 = calibrate from earlier days
        } else if (key == "--pov-max-rate-bps") {
            a.pov.max_rate_bps = cli::integer(val, key, 1, 9'999);
        } else if (key == "--pov-min-child") {
            a.pov.min_child = cli::positive(val, key);
        } else if (key == "--catchup-min") {
            a.pov.catchup_sec = a.passive.catchup_sec = static_cast<std::int32_t>(cli::integer(val, key, 0, 24 * 60) * 60);
        } else if (key == "--tape-includes-own") {
            a.pov.tape_includes_own = cli::integer(val, key, 0, 1) == 1;
        } else if (key == "--display") {
            a.iceberg.display_qty = cli::positive(val, key);
        } else if (key == "--iceberg-reprice-ticks") {
            a.iceberg.reprice_ticks = static_cast<std::int32_t>(cli::integer(val, key, 0, 1'000));
        } else if (key == "--passive-offset-ticks") {
            a.passive.offset_ticks = static_cast<std::int32_t>(cli::integer(val, key, 0, 1'000));
        } else if (key == "--passive-reprice-ticks") {
            a.passive.reprice_ticks = static_cast<std::int32_t>(cli::integer(val, key, 0, 1'000));
        } else if (key == "--profile") {
            a.profile = parse_profile_method(val);
        } else if (key == "--profile-cap-pct") {
            a.profile_cap_pct = cli::integer(val, key, 1, 100'000);
        } else if (key == "--blend-pct") {
            a.blend_pct = cli::integer(val, key, 0, 100);
        } else if (key == "--metrics") {
            a.metrics = cli::integer(val, key, 0, 1) == 1;
        } else if (key == "--side") {
            if (val != "buy" && val != "sell") throw std::invalid_argument("--side must be buy or sell");
            a.side = val == "buy" ? Side::Buy : Side::Sell;
        } else if (key == "--qty") {
            a.qty = cli::positive(val, key);
        } else if (key == "--start") {
            a.start_sec = parse_hhmm(val);
        } else if (key == "--end") {
            a.end_sec = parse_hhmm(val);
        } else if (key == "--slice-min") {
            a.slice_sec = static_cast<std::int32_t>(cli::integer(val, key, 1, 24 * 60) * 60);
        } else if (key == "--max-child") {
            a.max_child = cli::positive(val, key);
        } else if (key == "--threads") {
            if (val != "st" && val != "mt") throw std::invalid_argument("--threads must be st or mt");
            o.threads = val;
        } else if (key == "--wait") {
            if (!parse_wait_policy(val, o.wait)) throw std::invalid_argument("--wait must be spin, yield or block");
        } else if (key == "--cpus") {
            o.cpus = parse_cpu_list(val);
        } else if (key == "--queue-cap") {
            o.queue_cap = static_cast<std::size_t>(cli::integer(val, key, 2, 1 << 20));
        } else if (key == "--pace-tps") {
            o.pace_tps = cli::integer(val, key, 0, 100'000'000);
        } else if (key == "--rx-wait") {
            if (val != "poll" && val != "spin") throw std::invalid_argument("--rx-wait must be poll or spin");
            o.rx_spin = val == "spin";
        } else if (key == "--pace-wait") {
            if (val != "sleep" && val != "spin") throw std::invalid_argument("--pace-wait must be sleep or spin");
            o.pace_spin = val == "spin";
        } else if (key == "--repeat") {
            o.repeat = static_cast<int>(cli::integer(val, key, 1, 10'000));
        } else if (key == "--lookback") {
            a.lookback = static_cast<std::size_t>(cli::integer(val, key, 0, 10'000));
        } else {
            throw std::invalid_argument("unknown option " + key + " (try --help)");
        }
    }
    if (a.end_sec <= a.start_sec) throw std::invalid_argument("--end must be after --start");
    if (o.port_b != 0 && o.port_b == o.port_a) throw std::invalid_argument("--port-b must differ from --port-a");
    if ((!o.reset_kill.empty() || !o.trip_kill.empty()) && o.risk_state.empty()) {
        throw std::invalid_argument("--reset-kill-switch / --trip-kill-switch need --risk-state FILE");
    }
    if (o.orders == "auto") o.orders = o.feed == "udp" ? "tcp" : "sim";
    if (o.orders == "tcp" && o.feed != "udp") {
        throw std::invalid_argument("--orders tcp needs --feed udp: the exchange's market must be the one you trade on");
    }
    if (o.threads == "mt" && o.algo != "both" && o.algo != "twap" && o.algo != "vwap") {
        throw std::invalid_argument("--threads mt runs TWAP/VWAP only (Phase 7 algos: --threads st)");
    }
    a.tick_size = o.book.tick_size;
    o.spread.tick_size = o.book.tick_size;
    if (o.order_delay_ticks > 0 && (o.orders != "sim" || o.threads != "st")) {
        throw std::invalid_argument("--order-delay-ticks models latency in-process: needs --orders sim --threads st");
    }
    if (o.rx_spin && (o.feed != "udp" || o.threads != "st")) {
        throw std::invalid_argument("--rx-wait spin applies to --feed udp --threads st (mt: --wait spin)");
    }
    if (o.pace_spin && o.pace_tps <= 0) throw std::invalid_argument("--pace-wait needs --pace-tps");
    if (o.lockstep && (o.threads != "mt" || o.orders != "sim")) {
        throw std::invalid_argument("--lockstep needs --threads mt with in-process orders");
    }
    if ((o.pace_tps > 0 || o.repeat > 1) && o.feed != "file") {
        throw std::invalid_argument("--pace-tps / --repeat apply to --feed file (the exchange paces UDP with --rate)");
    }
    if (o.cpus.size() > 5) throw std::invalid_argument("--cpus takes at most 5 entries");
    return o;
}

// The in-process shared order book, if this run uses one (--orders sim --fill-model book).
std::unique_ptr<MatchingEngine> make_engine(const Options& o) {
    if (o.orders == "tcp" || o.fill_model != FillModel::Book) return nullptr;
    return std::make_unique<MatchingEngine>(o.book);
}

// How each pipeline reaches the exchange:
//   tcp                 a TcpOrderGateway per pipeline (the exchange process decides the model)
//   sim + book          a BookGateway per pipeline, all sessions on one shared engine
//   sim + touch         empty: each Pipeline builds its own ExchangeSim (the original model)
GatewayFactory gateway_factory(const Options& o, MatchingEngine* engine) {
    if (o.orders == "tcp") {
        const std::uint16_t port = o.order_port;
        if (o.order_session == "anonymous") {
            return [port] { return std::make_unique<TcpOrderGateway>("127.0.0.1", port); };
        }
        // One exchange session per pipeline; keys unique to this process run.
        const std::uint64_t base = (static_cast<std::uint64_t>(::getpid()) << 32) ^
                                   (static_cast<std::uint64_t>(std::time(nullptr)) << 8);
        auto next = std::make_shared<std::uint64_t>(0);
        const auto hb = static_cast<std::uint32_t>(o.heartbeat_ms);
        return [port, base, next, hb] {
            SessionConfig c;
            c.session_key = base + ++*next;
            c.heartbeat_ms = hb;
            return std::make_unique<TcpOrderGateway>("127.0.0.1", port, c);
        };
    }
    if (o.order_delay_ticks > 0) {  // Phase 8: modelled order latency around the in-process exchange
        const auto d = static_cast<std::uint32_t>(o.order_delay_ticks);
        if (engine) return [engine, d] { return std::make_unique<DelayedGateway>(std::make_unique<BookGateway>(*engine), d); };
        return [d] { return std::make_unique<DelayedGateway>(std::make_unique<ExchangeSim>(), d); };
    }
    if (engine) return [engine] { return std::make_unique<BookGateway>(*engine); };
    return {};
}

std::string orders_label(const Options& o) {
    if (o.orders != "tcp") return "in-process simulator";
    return "tcp 127.0.0.1:" + std::to_string(o.order_port) + ", one session per pipeline" +
           (o.order_session == "logon" ? ", logon + heartbeat " + std::to_string(o.heartbeat_ms) + " ms" : ", anonymous");
}

// Book mode only (touch-mode output stays byte-identical to the Phase 0 baseline).
void print_engine(const MatchingEngine* e) {
    if (!e) return;
    const EngineStats& b = e->stats();
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
    std::printf("\n== exchange: %s\n", describe(e->config()).c_str());
    std::printf("book  trades %llu  shares %lld (%lld against synthetic depth)  rejects %llu  cancels %llu"
                "  (expired %llu, self-trade %llu)\n",
                u(b.trades), static_cast<long long>(b.participant_qty), static_cast<long long>(b.synthetic_qty),
                u(b.rejects), u(b.cancels), u(b.expired), u(b.self_trade_cancels));
}

// ---- market data source -----------------------------------------------------

struct StreamInfo {
    std::string   label;        // where the ticks came from
    std::string   feed_report;  // UDP only: what the network did
    std::uint64_t ticks    = 0;
    TimestampNs   first_ts = 0;
    TimestampNs   last_ts  = 0;
};

// The file's ticks; with --repeat, N copies, each 7 days (and one sequence range) after the last,
// so day boundaries, time-of-day windows and sequence checks behave as for real data.
std::vector<Tick> file_ticks(const Options& o) {
    std::vector<Tick> ticks = bars_to_ticks(load_bars_csv(o.data), o.spread, o.bar_stamp);
    if (o.repeat <= 1 || ticks.empty()) return ticks;
    const std::size_t n = ticks.size();
    const SeqNum seq_span = ticks.back().seq - ticks.front().seq + 1;
    const TimestampNs week = 7LL * 24 * 3600 * 1'000'000'000LL;
    const TimestampNs span = ticks.back().ts_ns - ticks.front().ts_ns;
    const TimestampNs shift = (span / week + 1) * week;
    ticks.reserve(n * static_cast<std::size_t>(o.repeat));
    for (int r = 1; r < o.repeat; ++r) {
        for (std::size_t i = 0; i < n; ++i) {
            Tick t = ticks[i];
            t.seq += seq_span * static_cast<SeqNum>(r);
            t.ts_ns += shift * r;
            ticks.push_back(t);
        }
    }
    return ticks;
}

std::string file_label(const Options& o) {
    return o.repeat > 1 ? o.data + " x" + std::to_string(o.repeat) + " (synthetic copies, 7-day steps)" : o.data;
}

// "packets A ... lost ... " and the recovery line, for either receiver.
std::string feed_report(const Options& o, const MdReceiver& rx, const FeedArbiter& arb, bool got_end,
                        const FeedRecovery* rec) {
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
    char buf[256];
    std::snprintf(buf, sizeof buf, "packets A %llu%s  duplicates %llu  arrived early %llu  lost %llu  bad %llu  %s",
                  u(rx.packets(0)), o.port_b ? (" B " + std::to_string(rx.packets(1))).c_str() : "",
                  u(arb.duplicates()), u(arb.held()), u(arb.lost()), u(rx.bad_packets()),
                  got_end ? "end-of-session received" : "ended by idle timeout");
    std::string out = buf;
    if (rec) {
        const FeedRecoveryStats& s = rec->stats();
        std::snprintf(buf, sizeof buf,
                      "\n      recovery: %llu tick(s) retransmitted (%llu request(s), %llu failed), %llu snapshot(s),"
                      " %llu stale episode(s), recovery max %.1f ms, ended %s",
                      u(s.recovered_ticks), u(s.retransmit_requests), u(s.retransmit_failed), u(s.snapshots_applied),
                      u(s.stale_episodes), static_cast<double>(s.max_recovery_ns) / 1e6, to_string(rec->state()));
        out += buf;
    }
    return out;
}

std::vector<MdLineSpec> md_lines(const Options& o) {
    std::vector<MdLineSpec> lines{MdLineSpec{o.port_a, o.mcast_a, o.mcast_iface}};
    if (o.port_b != 0) lines.push_back(MdLineSpec{o.port_b, o.mcast_b, o.mcast_iface});
    return lines;
}

std::string udp_label(const Options& o) {
    const auto where = [](const std::string& group, std::uint16_t port) {
        return (group.empty() ? std::string("127.0.0.1") : group) + ":" + std::to_string(port);
    };
    return "udp " + where(o.mcast_a, o.port_a) + (o.port_b ? "," + where(o.mcast_b, o.port_b) : "");
}

// Calls on_tick for every tick from the chosen source, in sequence order.
// For UDP, `hook` lets order sessions share the receive loop.
StreamInfo stream_ticks(const Options& o, const TickCallback& on_tick, const PollHook* hook = nullptr,
                        const StaleCallback& on_stale = {}) {
    StreamInfo info;
    const auto count = [&](const Tick& t, std::int64_t rx_ns) {
        if (info.ticks++ == 0) info.first_ts = t.ts_ns;
        info.last_ts = t.ts_ns;
        on_tick(t, rx_ns);
    };

    if (o.feed == "file") {
        info.label = file_label(o);
        const std::vector<Tick> ticks = file_ticks(o);
        if (o.pace_tps <= 0) {
            for (const Tick& t : ticks) count(t, 0);
            return info;
        }
        // Paced: each tick "arrives" at its scheduled time; latency is measured from there, so
        // falling behind shows up as latency, as it would with a real feed.
        const std::int64_t start = mono_ns() + 1'000'000;
        for (std::size_t i = 0; i < ticks.size(); ++i) {
            const std::int64_t at =
                start + static_cast<std::int64_t>(static_cast<double>(i) * 1e9 / static_cast<double>(o.pace_tps));
            wait_until_ns(at, o.pace_spin);
            count(ticks[i], at);
        }
        return info;
    }

    MdReceiver rx(md_lines(o), 10'000'000);
    rx.set_busy_poll(o.rx_spin);
    if (o.recovery_port != 0) {
        rx.enable_recovery("127.0.0.1", o.recovery_port);
        rx.set_stale_callback(on_stale);
    }

    info.label = udp_label(o);
    std::fprintf(stderr, "waiting for market data on %s ...\n", info.label.c_str());
    if (!rx.run(count, o.wait_sec * 1'000, 2'000, hook)) {
        throw std::runtime_error("no market data within " + std::to_string(o.wait_sec) + " s (is ./build/exchange running?)");
    }

    info.feed_report = feed_report(o, rx, rx.arbiter(), rx.got_end_of_session(), rx.recovery());
    return info;
}

std::string rupees(Price p) { return "Rs " + format_price(p); }

std::string g_latency_samples;  // set from Options in main (report_latency has no Options)
bool g_invariants_broken = false;  // a day-end accounting check failed: exit status 3

void report_latency(const LatencyRecorder& latency) {
    latency.print(stdout);
    latency.write_csv("results/latency.csv");
    std::printf("written: results/latency.csv\n");
    if (!g_latency_samples.empty()) {
        latency.write_samples_csv(g_latency_samples);
        std::printf("written: %s\n", g_latency_samples.c_str());
    }
}

// ---- risk options (Phase 4) ---------------------------------------------------

void apply_risk_options(const Options& o, RiskLimits& l) {
    if (o.max_open_orders >= 0) l.max_open_orders = o.max_open_orders;
    if (o.max_orders_per_sec >= 0) {
        l.max_orders_per_window = o.max_orders_per_sec;
        l.rate_window_ns = 1'000'000'000;
    }
    if (o.collar_bps >= 0) l.collar_bps = o.collar_bps;
    if (o.max_loss_rupees >= 0) l.max_loss = o.max_loss_rupees * kPaisePerRupee;
}

// Opens the account's state file; a tripped or unreadable state is reported, not fatal: the
// engine then refuses every order, which is the point.
void attach_risk_state(const Options& o, RiskEngine& risk) {
    if (o.risk_state.empty()) return;
    std::string err;
    if (!risk.attach_state_file(o.risk_state, &err)) std::fprintf(stderr, "risk state: %s\n", err.c_str());
}

// --trip-kill-switch / --reset-kill-switch: an operator action on the state file, then exit.
int kill_switch_command(const Options& o) {
    RiskEngine risk{RiskLimits{}};
    attach_risk_state(o, risk);
    const bool was = risk.killed();
    bool ok = true;
    if (!o.trip_kill.empty()) {
        risk.trip_kill_switch(KillReason::Manual, 0);
        ok = risk.state_write_errors() == 0;
    } else {
        ok = risk.reset_kill_switch(o.reset_kill, 0);
    }
    std::printf("kill switch  %s: was %s, now %s%s\n", o.risk_state.c_str(), was ? "TRIPPED" : "clear",
                risk.killed() ? "TRIPPED" : "clear", ok ? "" : " (state file NOT written)");
    return ok ? 0 : 1;
}

void print_risk_files(const Options& o, std::uint64_t rows, bool failed, bool killed) {
    if (!o.risk_log.empty()) {
        std::printf("risk log     %llu decision(s) appended to %s%s\n", static_cast<unsigned long long>(rows),
                    o.risk_log.c_str(), failed ? " (WRITE FAILED)" : "");
    }
    if (!o.risk_state.empty()) {
        std::printf("risk state   %s: kill switch %s\n", o.risk_state.c_str(), killed ? "TRIPPED" : "clear");
    }
}

// ---- periodic: the Phase 2 placeholder, kept as a regression check ---------

void run_periodic(const Options& o) {
    RiskLimits l;
    l.max_order_qty = 100;
    l.max_order_notional = 2'00'000 * kPaisePerRupee;  // Rs 2 lakh
    l.max_long_qty = 400;
    l.max_short_qty = 400;
    l.max_loss = 10'000 * kPaisePerRupee;              // Rs 10,000
    apply_risk_options(o, l);

    PeriodicStrategy strategy(Side::Buy, 50, 10);  // 10 shares every 50 ticks
    const std::unique_ptr<MatchingEngine> engine = make_engine(o);
    const GatewayFactory make_gateway = gateway_factory(o, engine.get());

    std::unique_ptr<LatencyRecorder> latency;
    if (o.latency) latency = std::make_unique<LatencyRecorder>(200'000, kSingleThreadStages);

    // Built on the first tick: by then the exchange is up and accepting orders.
    std::unique_ptr<Pipeline> pipeline;
    const PollHook hook{[&](std::vector<int>& fds) {
                            if (pipeline && pipeline->order_fd() >= 0) fds.push_back(pipeline->order_fd());
                        },
                        [&] { pipeline->poll_reports(); }};
    const StreamInfo info = stream_ticks(
        o,
        [&](const Tick& t, std::int64_t rx_ns) {
            if (!pipeline) {
                pipeline = make_gateway ? std::make_unique<Pipeline>(strategy, l, make_gateway())
                                        : std::make_unique<Pipeline>(strategy, l);
                pipeline->reserve(4'096);
                pipeline->set_latency_recorder(latency.get());
                attach_risk_state(o, pipeline->risk());
            }
            pipeline->on_tick(t, rx_ns);
        },
        &hook);
    if (info.ticks == 0 || !pipeline) throw std::runtime_error("no ticks received");
    pipeline->settle(2'000);  // collect reports still in flight
    const Pipeline& p = *pipeline;

    const MarketState& m = p.feed().state();
    const PositionView pos = p.oms().view(m.last);
    const OmsStats& st = p.oms().stats();
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };

    std::printf("== market   %s\n", info.label.c_str());
    if (!info.feed_report.empty()) {
        std::printf("feed         %s\n", info.feed_report.c_str());
        std::printf("orders       %s\n", orders_label(o).c_str());
    }
    std::printf("ticks        %llu replayed, %llu applied, %llu gaps, %llu stale, %llu bad\n", u(info.ticks),
                u(p.feed().applied()), u(p.feed().gaps()), u(p.feed().stale()), u(p.feed().bad()));
    std::printf("last price   %s   market VWAP %s\n", rupees(m.last).c_str(), rupees(m.vwap()).c_str());

    std::printf("\n== strategy -> risk\n");
    std::printf("intents      %llu\n", u(p.intents()));
    for (int i = 0; i < static_cast<int>(RiskResult::Count_); ++i) {
        const auto r = static_cast<RiskResult>(i);
        if (p.risk().count(r) > 0) std::printf("  %-20s %llu\n", to_string(r), u(p.risk().count(r)));
    }
    const std::string kill = !p.risk().killed() ? "not tripped"
                             : p.kill_ts() > 0  ? "TRIPPED at " + format_ist(p.kill_ts())
                                                : std::string("TRIPPED before the first order (") + to_string(p.risk().kill_reason()) + ")";
    std::printf("kill switch  %s\n", kill.c_str());
    bool log_failed = false;
    if (!o.risk_log.empty()) log_failed = !p.risk().log().write_csv(o.risk_log, "periodic", false);
    print_risk_files(o, p.risk().log().size(), log_failed, p.risk().killed());

    std::printf("\n== execution -> exchange -> OMS\n");
    std::printf("orders %llu  acks %llu  fills %llu  rejects %llu  anomalies %llu  still open %zu\n", u(st.orders),
                u(st.acks), u(st.fills), u(st.rejects), u(st.anomalies), p.oms().open_orders());
    if (o.orders == "tcp") {
        std::printf("late fills   %zu of %llu orders filled on a later tick than the one they were decided on\n",
                    p.oms().late_fill_orders(), u(st.orders));
    }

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

    {  // no parent order in this mode: OMS and risk accounting only
        std::string why;
        if (!p.oms().check_invariants(&why)) why = "OMS: " + why;
        else if (!p.risk().check_invariants(&why)) why = "risk: " + why;
        else why.clear();
        if (!why.empty()) {
            std::printf("INVARIANTS BROKEN: %s\n", why.c_str());
            g_invariants_broken = true;
        } else {
            std::fprintf(stderr, "invariants: ok (OMS, risk)\n");
        }
    }

    print_engine(engine.get());
    p.oms().write_fills_csv("results/fills.csv");
    std::printf("\nfills written to results/fills.csv\n");
    if (latency) report_latency(*latency);
}

// ---- TWAP / VWAP ------------------------------------------------------------

std::vector<Algo> algos_of(const Options& o) {
    std::vector<Algo> algos;
    if (o.algo == "both") return {Algo::Twap, Algo::Vwap};
    if (o.algo == "all") return {Algo::Twap, Algo::Vwap, Algo::Pov, Algo::Iceberg, Algo::Passive};
    std::size_t from = 0;
    while (from <= o.algo.size()) {
        const std::size_t comma = std::min(o.algo.find(',', from), o.algo.size());
        const Algo a = parse_algo(o.algo.substr(from, comma - from));
        if (std::find(algos.begin(), algos.end(), a) != algos.end()) throw std::invalid_argument("--algo lists an algo twice");
        algos.push_back(a);
        from = comma + 1;
    }
    return algos;
}

// Risk options, risk log, kill-switch state and journals: the same for both modes. The hook
// runs wherever pipelines are made (the OMS thread in mt mode); `journals` outlives them.
template <typename Session>
void configure_session(const Options& o, Session& session, std::vector<std::unique_ptr<OrderJournal>>& journals) {
    session.set_limits_hook([&o](RiskLimits& l) { apply_risk_options(o, l); });
    if (!o.risk_log.empty()) {
        std::filesystem::remove(o.risk_log);  // each run logs afresh
        session.set_risk_log(o.risk_log);
    }
    if (!o.journal_dir.empty()) std::filesystem::create_directories(o.journal_dir);
    if (!o.journal_dir.empty() || !o.risk_state.empty()) {
        session.set_pipeline_hook([&o, &session, &journals](Pipeline& p, std::int32_t date, std::size_t algo) {
            attach_risk_state(o, p.risk());
            if (o.journal_dir.empty()) return;
            const std::string path = o.journal_dir + "/" + std::to_string(date) + "_" +
                                     algo_slug(session.algos()[algo]) + ".journal";
            std::filesystem::remove(path);  // each run journals afresh
            journals.push_back(std::make_unique<OrderJournal>(path, static_cast<std::uint64_t>(date) * 16 + algo));
            p.set_journal(journals.back().get());
        });
    }
}

// Everything printed and written after a run, identical for both modes.
template <typename Session>
void report_algo_run(const Options& o, const Session& session, const StreamInfo& info, const MatchingEngine* engine,
                     const std::vector<std::unique_ptr<OrderJournal>>& journals) {
    if (info.ticks == 0) throw std::runtime_error("no ticks received");
    std::printf("data  %s: %llu ticks over %zu day(s), %s to %s\n", info.label.c_str(),
                static_cast<unsigned long long>(info.ticks), session.days(),
                format_date(ist_date(info.first_ts)).c_str(), format_date(ist_date(info.last_ts)).c_str());
    if (!info.feed_report.empty()) {
        std::printf("feed  %s\n", info.feed_report.c_str());
        std::printf("orders  %s\n", orders_label(o).c_str());
    }

    print_algo_results(session.config(), session.algos(), session.all_results());
    print_engine(engine);
    if (o.orders == "tcp" && o.order_session == "logon") {
        const LinkSummary& l = session.links();
        std::printf("\norder links  outages %llu  reconciled %llu  halted %llu  status requests %llu\n",
                    static_cast<unsigned long long>(l.outages), static_cast<unsigned long long>(l.reconciliations),
                    static_cast<unsigned long long>(l.failed), static_cast<unsigned long long>(l.status_requests));
    }
    if (!journals.empty()) {
        std::uint64_t records = 0, bytes = 0;
        for (const auto& j : journals) {
            records += j->stats().records;
            bytes += j->stats().bytes;
        }
        std::printf("journal      %zu file(s) in %s, %llu records, %llu bytes (fsync: none)\n", journals.size(),
                    o.journal_dir.c_str(), static_cast<unsigned long long>(records), static_cast<unsigned long long>(bytes));
    }

    bool killed_at_end = false;
    if (!o.risk_state.empty()) {
        RiskEngine probe{RiskLimits{}};  // what the file says now, after every pipeline ran
        attach_risk_state(o, probe);
        killed_at_end = probe.killed();
    }
    print_risk_files(o, session.risk_log_rows(), session.risk_log_failed(), killed_at_end);
    // Stdout stays byte-identical when the checks hold (the regression compares it); a failure
    // goes to stdout and the exit status.
    const InvariantTally& inv = session.invariants();
    if (inv.broken > 0) {
        std::printf("INVARIANTS BROKEN in %llu of %llu pipeline-day(s); first: %s\n",
                    static_cast<unsigned long long>(inv.broken), static_cast<unsigned long long>(inv.checked),
                    inv.first_failure.c_str());
        g_invariants_broken = true;
    } else {
        std::fprintf(stderr, "invariants: ok (%llu pipeline-day(s): OMS, risk, parent qty, peak exposure)\n",
                     static_cast<unsigned long long>(inv.checked));
    }
    const std::vector<std::string> written =
        write_algo_results(session.config(), session.algos(), session.all_results(), "results");
    std::printf("\nwritten: ");
    for (std::size_t i = 0; i < written.size(); ++i) std::printf("%s%s", i ? ", " : "", written[i].c_str());
    std::printf("\n");
}

// --perf: throughput and CPU of the streaming part of the run.
void print_perf(const char* mode, std::uint64_t ticks, std::int64_t wall_ns, const ProcessCpu& before,
                const ProcessCpu& after) {
    const double wall_ms = static_cast<double>(wall_ns) / 1e6;
    const double user_ms = static_cast<double>(after.user_ns - before.user_ns) / 1e6;
    const double sys_ms = static_cast<double>(after.sys_ns - before.sys_ns) / 1e6;
    std::printf("\n== perf (%s)\nthroughput  %llu ticks in %.1f ms = %.0f ticks/s\n", mode,
                static_cast<unsigned long long>(ticks), wall_ms,
                wall_ms > 0 ? static_cast<double>(ticks) / (wall_ms / 1e3) : 0.0);
    std::printf("cpu         user %.1f ms + sys %.1f ms = %.2f cores busy on average\n", user_ms, sys_ms,
                wall_ms > 0 ? (user_ms + sys_ms) / wall_ms : 0.0);
}

void run_algos(const Options& o) {
    const std::vector<Algo> algos = algos_of(o);
    const std::unique_ptr<MatchingEngine> engine = make_engine(o);
    AlgoSession session(o.algo_cfg, algos, gateway_factory(o, engine.get()));
    std::unique_ptr<LatencyRecorder> latency;
    if (o.latency) {
        latency = std::make_unique<LatencyRecorder>(200'000, kSingleThreadStages);
        session.set_latency_recorder(latency.get());
    }
    std::vector<std::unique_ptr<OrderJournal>> journals;  // outlive their pipelines
    configure_session(o, session, journals);

    const ProcessCpu cpu0 = process_cpu();
    const std::int64_t t0 = mono_ns();
    const PollHook hook{[&](std::vector<int>& fds) { session.add_order_fds(fds); }, [&] { session.poll_reports(); }};
    const StreamInfo info =
        stream_ticks(o, [&](const Tick& t, std::int64_t rx_ns) { session.on_tick(t, rx_ns); }, &hook,
                     [&](bool stale) { session.set_market_stale(stale); });
    session.finish();
    const std::int64_t wall = mono_ns() - t0;
    const ProcessCpu cpu1 = process_cpu();

    report_algo_run(o, session, info, engine.get(), journals);
    if (latency) report_latency(*latency);
    if (o.perf) print_perf("--threads st", info.ticks, wall, cpu0, cpu1);
}

void print_threads(const Options& o, const ThreadedSession& s) {
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
    std::printf("\n== threads (--threads mt, wait %s, ring capacity %zu, lockstep %s)\n", to_string(o.wait),
                s.queues().front().capacity, o.lockstep ? "on" : "off");
    std::printf("%-10s %5s %8s %10s %10s %6s\n", "thread", "cpu", "pinned", "cpu ms", "wall ms", "busy");
    for (const ThreadReport& t : s.threads()) {
        const double c = static_cast<double>(t.cpu_ns) / 1e6, w = static_cast<double>(t.wall_ns) / 1e6;
        std::printf("%-10s %5s %8s %10.1f %10.1f %5.0f%%\n", t.name.c_str(),
                    t.cpu < 0 ? "any" : std::to_string(t.cpu).c_str(), t.cpu < 0 ? "-" : t.pinned ? "yes" : "FAILED",
                    c, w, w > 0 ? 100.0 * c / w : 0.0);
    }
    std::printf("%-18s %6s %10s %12s %10s %10s %10s\n", "ring", "cap", "messages", "full (wait)", "high-water",
                "sleeps", "wake-ups");
    for (const QueueReport& q : s.queues()) {
        std::printf("%-18s %6zu %10llu %12llu %10llu %10llu %10llu\n", q.name, q.capacity, u(q.pushes),
                    u(q.full_events), u(q.high_water), u(q.consumer_sleeps), u(q.rings));
    }
    std::printf("(sleeps / wake-ups: Block policy only; oms sleeps on one doorbell for both of its rings)\n");
    std::printf("late reports for closed pipelines %llu  events taken while the command ring was full %llu"
                "  position-view reads retried %llu\n",
                u(s.late_events()), u(s.stashed_events()), u(s.view_retries()));
}

void run_algos_mt(const Options& o) {
    const std::unique_ptr<MatchingEngine> engine = make_engine(o);  // used only by the gateway thread
    ThreadingConfig tc;
    tc.wait = o.wait;
    tc.cpus = o.cpus;
    tc.queue_capacity = o.queue_cap;
    tc.lockstep = o.lockstep;
    tc.latency = o.latency;
    std::vector<Tick> ticks;
    if (o.feed == "file") {
        ticks = file_ticks(o);
        tc.latency_capacity = std::max<std::size_t>(ticks.size() * 3 + 1'024, 4'096);  // oms -> gateway carries ~2.3 messages a tick
    } else {
        tc.latency_capacity = 50'000;  // per stage per thread: ~20 days of minute ticks
    }
    ThreadedSession session(o.algo_cfg, algos_of(o), gateway_factory(o, engine.get()), o.orders == "tcp", tc);
    std::vector<std::unique_ptr<OrderJournal>> journals;  // written on the OMS thread, read after the join
    configure_session(o, session, journals);

    StreamInfo info;
    const ProcessCpu cpu0 = process_cpu();
    if (o.feed == "file") {
        info.label = file_label(o);
        session.run_file(ticks, o.pace_tps, o.pace_spin);
    } else {
        info.label = udp_label(o);
        NetworkFeedConfig fc;
        fc.lines = md_lines(o);
        fc.recovery_port = o.recovery_port;
        fc.first_packet_timeout_ms = o.wait_sec * 1'000;
        session.open_network(fc);
        std::fprintf(stderr, "waiting for market data on %s ...\n", info.label.c_str());
        if (!session.run_network()) {
            throw std::runtime_error("no market data within " + std::to_string(o.wait_sec) +
                                     " s (is ./build/exchange running?)");
        }
        const MdSequencer& seq = *session.sequencer();
        info.feed_report = feed_report(o, *session.receiver(), seq.arbiter(), seq.got_end_of_session(), seq.recovery());
    }
    const ProcessCpu cpu1 = process_cpu();
    info.ticks = session.ticks();
    info.first_ts = session.first_ts();
    info.last_ts = session.last_ts();

    report_algo_run(o, session, info, engine.get(), journals);
    if (session.latency()) report_latency(*session.latency());
    print_threads(o, session);
    if (o.perf) print_perf("--threads mt", info.ticks, session.run_wall_ns(), cpu0, cpu1);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::optional<Options> opts = parse_args(argc, argv);
        if (!opts) return 0;
        g_latency_samples = opts->latency_samples;

        if (!opts->replay_journal.empty()) {
            OMS oms;
            const ReplayResult r = replay_journal(opts->replay_journal, oms);
            const OmsStats& st = oms.stats();
            const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
            std::printf("journal %s: %s%s\n", opts->replay_journal.c_str(), r.ok ? "ok" : "NOT ok: ",
                        r.ok ? "" : r.error.c_str());
            std::printf("records %llu  orders %llu  reports %llu  good bytes %zu  torn tail %zu  resume exec id %llu\n",
                        u(r.records), u(r.new_orders), u(r.reports), r.good_bytes, r.torn_bytes, u(r.max_exec_id));
            std::printf("rebuilt OMS: orders %llu  fills %llu  bought %lld  sold %lld  open %zu  uncertain %zu  anomalies %llu"
                        "  invariants %s\n",
                        u(st.orders), u(st.fills), static_cast<long long>(st.bought_qty),
                        static_cast<long long>(st.sold_qty), oms.open_orders(), oms.uncertain_orders(),
                        u(st.anomalies), oms.check_invariants() ? "hold" : "BROKEN");
            return r.ok ? 0 : 1;
        }
        if (!opts->reset_kill.empty() || !opts->trip_kill.empty()) return kill_switch_command(*opts);
        std::filesystem::create_directories("results");
        if (opts->algo == "periodic") {
            run_periodic(*opts);
        } else if (opts->threads == "mt") {
            run_algos_mt(*opts);
        } else {
            run_algos(*opts);
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return g_invariants_broken ? 3 : 0;
}
