// mini_oms: the trading side. Market data comes from a CSV file or, from
// Phase 4, over UDP from the separate `exchange` program.
//
//   ./build/mini_oms                       TWAP and VWAP from the CSV file
//   ./build/mini_oms --feed udp            same, from the network (start this first,
//                                          then ./build/exchange in another terminal)
//   ./build/mini_oms --algo periodic       the Phase 2 placeholder strategy
//
// Orders still fill against an in-process ExchangeSim fed with the received
// ticks. Phase 5 sends them to the exchange over TCP instead.

#include "cli.h"
#include "csv_loader.h"
#include "md_receiver.h"
#include "pipeline.h"
#include "session.h"
#include "time_util.h"
#include "types.h"

#include <cstdio>
#include <exception>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace oms;

constexpr Price kHalfSpread = 5;  // synthetic spread: 0.05 each side of close

// ---- command line -----------------------------------------------------------

struct Options {
    std::string   feed     = "file";
    std::string   data     = "data/RELIANCE_1m.csv";
    std::uint16_t port_a   = 30001;
    std::uint16_t port_b   = 0;  // 0 = single line
    int           wait_sec = 60;
    std::string   algo     = "both";
    AlgoConfig    algo_cfg;
};

constexpr const char* kUsage = R"(usage: mini_oms [options]
market data:
  --feed SRC         file | udp (default file)
  --data PATH        bars CSV for --feed file (default data/RELIANCE_1m.csv)
  --port-a N         UDP port of line A for --feed udp (default 30001)
  --port-b N         UDP port of line B, 0 = no line B (default 0)
  --wait-sec N       give up if no UDP data arrives in N seconds (default 60)
strategy:
  --algo NAME        both | twap | vwap | periodic (default both)
  --side SIDE        buy | sell (default buy)
  --qty N            parent order size in shares, per day (default 5000)
  --start HH:MM      window start, IST (default 09:30)
  --end HH:MM        window end, IST (default 15:00)
  --slice-min N      bucket length in minutes (default 5)
  --max-child N      largest child order in shares (default 500)
  --lookback N       days of history for the VWAP volume profile (default 5)
)";

// Returns nullopt when --help was printed.
std::optional<Options> parse_args(int argc, char** argv) {
    Options o;
    AlgoConfig& a = o.algo_cfg;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (key == "-h" || key == "--help") {
            std::fputs(kUsage, stdout);
            return std::nullopt;
        }
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + key);
        const std::string val = argv[++i];

        if (key == "--feed") {
            if (val != "file" && val != "udp") throw std::invalid_argument("--feed must be file or udp");
            o.feed = val;
        } else if (key == "--data") {
            o.data = val;
        } else if (key == "--port-a") {
            o.port_a = cli::port(val, key);
        } else if (key == "--port-b") {
            o.port_b = cli::port(val, key, true);
        } else if (key == "--wait-sec") {
            o.wait_sec = static_cast<int>(cli::integer(val, key, 1, 3'600));
        } else if (key == "--algo") {
            if (val != "both" && val != "twap" && val != "vwap" && val != "periodic") {
                throw std::invalid_argument("--algo must be both, twap, vwap or periodic");
            }
            o.algo = val;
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
        } else if (key == "--lookback") {
            a.lookback = static_cast<std::size_t>(cli::integer(val, key, 1, 10'000));
        } else {
            throw std::invalid_argument("unknown option " + key + " (try --help)");
        }
    }
    if (a.end_sec <= a.start_sec) throw std::invalid_argument("--end must be after --start");
    if (o.port_b != 0 && o.port_b == o.port_a) throw std::invalid_argument("--port-b must differ from --port-a");
    return o;
}

// ---- market data source -----------------------------------------------------

struct StreamInfo {
    std::string   label;        // where the ticks came from
    std::string   feed_report;  // UDP only: what the network did
    std::uint64_t ticks    = 0;
    TimestampNs   first_ts = 0;
    TimestampNs   last_ts  = 0;
};

// Calls on_tick for every tick from the chosen source, in sequence order.
StreamInfo stream_ticks(const Options& o, const std::function<void(const Tick&)>& on_tick) {
    StreamInfo info;
    const auto count = [&](const Tick& t) {
        if (info.ticks++ == 0) info.first_ts = t.ts_ns;
        info.last_ts = t.ts_ns;
        on_tick(t);
    };

    if (o.feed == "file") {
        info.label = o.data;
        for (const Tick& t : bars_to_ticks(load_bars_csv(o.data), kHalfSpread)) count(t);
        return info;
    }

    std::vector<std::uint16_t> ports{o.port_a};
    if (o.port_b != 0) ports.push_back(o.port_b);
    MdReceiver rx(ports);

    info.label = "udp 127.0.0.1:" + std::to_string(o.port_a) + (o.port_b ? "," + std::to_string(o.port_b) : "");
    std::fprintf(stderr, "waiting for market data on %s ...\n", info.label.c_str());
    if (!rx.run(count, o.wait_sec * 1'000)) {
        throw std::runtime_error("no market data within " + std::to_string(o.wait_sec) + " s (is ./build/exchange running?)");
    }

    const FeedArbiter& arb = rx.arbiter();
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
    char buf[256];
    std::snprintf(buf, sizeof buf, "packets A %llu%s  duplicates %llu  arrived early %llu  lost %llu  bad %llu  %s",
                  u(rx.packets(0)), o.port_b ? (" B " + std::to_string(rx.packets(1))).c_str() : "",
                  u(arb.duplicates()), u(arb.held()), u(arb.lost()), u(rx.bad_packets()),
                  rx.got_end_of_session() ? "end-of-session received" : "ended by idle timeout");
    info.feed_report = buf;
    return info;
}

std::string rupees(Price p) { return "Rs " + format_price(p); }

// ---- periodic: the Phase 2 placeholder, kept as a regression check ---------

void run_periodic(const Options& o) {
    RiskLimits l;
    l.max_order_qty = 100;
    l.max_order_notional = 2'00'000 * kPaisePerRupee;  // Rs 2 lakh
    l.max_position = 400;
    l.max_loss = 10'000 * kPaisePerRupee;              // Rs 10,000

    PeriodicStrategy strategy(Side::Buy, 50, 10);  // 10 shares every 50 ticks
    Pipeline p(strategy, l);
    const StreamInfo info = stream_ticks(o, [&](const Tick& t) { p.on_tick(t); });
    if (info.ticks == 0) throw std::runtime_error("no ticks received");

    const MarketState& m = p.feed().state();
    const PositionView pos = p.oms().view(m.last);
    const OmsStats& st = p.oms().stats();
    const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };

    std::printf("== market   %s\n", info.label.c_str());
    if (!info.feed_report.empty()) std::printf("feed         %s\n", info.feed_report.c_str());
    std::printf("ticks        %llu replayed, %llu applied, %llu gaps, %llu stale, %llu bad\n", u(info.ticks),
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
}

// ---- TWAP / VWAP ------------------------------------------------------------

void run_algos(const Options& o) {
    std::vector<Algo> algos;
    if (o.algo == "both" || o.algo == "twap") algos.push_back(Algo::Twap);
    if (o.algo == "both" || o.algo == "vwap") algos.push_back(Algo::Vwap);

    AlgoSession session(o.algo_cfg, algos);
    const StreamInfo info = stream_ticks(o, [&](const Tick& t) { session.on_tick(t); });
    session.finish();
    if (info.ticks == 0) throw std::runtime_error("no ticks received");

    std::printf("data  %s: %llu ticks over %zu day(s), %s to %s\n", info.label.c_str(),
                static_cast<unsigned long long>(info.ticks), session.days(),
                format_date(ist_date(info.first_ts)).c_str(), format_date(ist_date(info.last_ts)).c_str());
    if (!info.feed_report.empty()) std::printf("feed  %s\n", info.feed_report.c_str());

    print_algo_results(session);

    const std::vector<std::string> written = write_algo_results(session, "results");
    std::printf("\nwritten: ");
    for (std::size_t i = 0; i < written.size(); ++i) std::printf("%s%s", i ? ", " : "", written[i].c_str());
    std::printf("\n");
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::optional<Options> opts = parse_args(argc, argv);
        if (!opts) return 0;

        std::filesystem::create_directories("results");
        if (opts->algo == "periodic") {
            run_periodic(*opts);
        } else {
            run_algos(*opts);
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return 0;
}
