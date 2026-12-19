// mini_oms: the trading side.
//
//   ./build/mini_oms                  CSV file in, orders filled in-process
//   ./build/mini_oms --feed udp       market data over UDP from ./build/exchange,
//                                     orders over TCP to it (start this first,
//                                     then ./build/exchange in another terminal)
//   ./build/mini_oms --algo periodic  the Phase 2 placeholder strategy
//   ./build/mini_oms --latency        also time every stage of the hot path

#include "cli.h"
#include "csv_loader.h"
#include "latency.h"
#include "md_receiver.h"
#include "pipeline.h"
#include "session.h"
#include "tcp_gateway.h"
#include "time_util.h"
#include "types.h"

#include <cstdio>
#include <exception>
#include <filesystem>
#include <functional>
#include <memory>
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
    std::string   orders   = "auto";  // sim | tcp; auto = tcp with --feed udp, sim with --feed file
    std::uint16_t order_port = 31001;
    std::string   algo     = "both";
    AlgoConfig    algo_cfg;
    bool          latency  = false;
    FillModel     fill_model = FillModel::Book;  // in-process exchange model (--orders sim)
    BookConfig    book;
};

constexpr const char* kUsage = R"(usage: mini_oms [options]
market data:
  --feed SRC         file | udp (default file)
  --data PATH        bars CSV for --feed file (default data/RELIANCE_1m.csv)
  --port-a N         UDP port of line A for --feed udp (default 30001)
  --port-b N         UDP port of line B, 0 = no line B (default 0)
  --wait-sec N       give up if no UDP data arrives in N seconds (default 60)
orders:
  --orders WHERE     sim (fill in-process) | tcp (send to the exchange)
                     (default: tcp with --feed udp, sim with --feed file)
  --order-port N     exchange order-entry TCP port (default 31001)
strategy:
  --algo NAME        both | twap | vwap | periodic (default both)
  --side SIDE        buy | sell (default buy)
  --qty N            parent order size in shares, per day (default 5000)
  --start HH:MM      window start, IST (default 09:30)
  --end HH:MM        window end, IST (default 15:00)
  --slice-min N      bucket length in minutes (default 5)
  --max-child N      largest child order in shares (default 500)
  --lookback N       days of history for the VWAP volume profile (default 5)
measurement:
  --latency          time every stage of the hot path; prints p50/p99/max and
                     writes results/latency.csv (off by default: no clock reads)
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
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + key);
        const std::string val = argv[++i];

        if (cli::book_option(key, val, o.fill_model, o.book)) continue;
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
        } else if (key == "--orders") {
            if (val != "sim" && val != "tcp") throw std::invalid_argument("--orders must be sim or tcp");
            o.orders = val;
        } else if (key == "--order-port") {
            o.order_port = cli::port(val, key);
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
    if (o.orders == "auto") o.orders = o.feed == "udp" ? "tcp" : "sim";
    if (o.orders == "tcp" && o.feed != "udp") {
        throw std::invalid_argument("--orders tcp needs --feed udp: the exchange's market must be the one you trade on");
    }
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
        return [port] { return std::make_unique<TcpOrderGateway>("127.0.0.1", port); };
    }
    if (engine) return [engine] { return std::make_unique<BookGateway>(*engine); };
    return {};
}

std::string orders_label(const Options& o) {
    return o.orders == "tcp" ? "tcp 127.0.0.1:" + std::to_string(o.order_port) + ", one session per pipeline"
                             : "in-process simulator";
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

// Calls on_tick for every tick from the chosen source, in sequence order.
// For UDP, `hook` lets order sessions share the receive loop.
StreamInfo stream_ticks(const Options& o, const TickCallback& on_tick, const PollHook* hook = nullptr) {
    StreamInfo info;
    const auto count = [&](const Tick& t, std::int64_t rx_ns) {
        if (info.ticks++ == 0) info.first_ts = t.ts_ns;
        info.last_ts = t.ts_ns;
        on_tick(t, rx_ns);
    };

    if (o.feed == "file") {
        info.label = o.data;
        for (const Tick& t : bars_to_ticks(load_bars_csv(o.data), kHalfSpread)) count(t, 0);
        return info;
    }

    std::vector<std::uint16_t> ports{o.port_a};
    if (o.port_b != 0) ports.push_back(o.port_b);
    MdReceiver rx(ports);

    info.label = "udp 127.0.0.1:" + std::to_string(o.port_a) + (o.port_b ? "," + std::to_string(o.port_b) : "");
    std::fprintf(stderr, "waiting for market data on %s ...\n", info.label.c_str());
    if (!rx.run(count, o.wait_sec * 1'000, 2'000, hook)) {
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

void report_latency(const LatencyRecorder& latency) {
    latency.print(stdout);
    latency.write_csv("results/latency.csv");
    std::printf("written: results/latency.csv\n");
}

// ---- periodic: the Phase 2 placeholder, kept as a regression check ---------

void run_periodic(const Options& o) {
    RiskLimits l;
    l.max_order_qty = 100;
    l.max_order_notional = 2'00'000 * kPaisePerRupee;  // Rs 2 lakh
    l.max_position = 400;
    l.max_loss = 10'000 * kPaisePerRupee;              // Rs 10,000

    PeriodicStrategy strategy(Side::Buy, 50, 10);  // 10 shares every 50 ticks
    const std::unique_ptr<MatchingEngine> engine = make_engine(o);
    const GatewayFactory make_gateway = gateway_factory(o, engine.get());

    std::unique_ptr<LatencyRecorder> latency;
    if (o.latency) latency = std::make_unique<LatencyRecorder>();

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
    std::printf("kill switch  %s\n",
                p.risk().killed() ? ("TRIPPED at " + format_ist(p.kill_ts())).c_str() : "not tripped");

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

    print_engine(engine.get());
    p.oms().write_fills_csv("results/fills.csv");
    std::printf("\nfills written to results/fills.csv\n");
    if (latency) report_latency(*latency);
}

// ---- TWAP / VWAP ------------------------------------------------------------

void run_algos(const Options& o) {
    std::vector<Algo> algos;
    if (o.algo == "both" || o.algo == "twap") algos.push_back(Algo::Twap);
    if (o.algo == "both" || o.algo == "vwap") algos.push_back(Algo::Vwap);

    const std::unique_ptr<MatchingEngine> engine = make_engine(o);
    AlgoSession session(o.algo_cfg, algos, gateway_factory(o, engine.get()));
    std::unique_ptr<LatencyRecorder> latency;
    if (o.latency) {
        latency = std::make_unique<LatencyRecorder>();
        session.set_latency_recorder(latency.get());
    }

    const PollHook hook{[&](std::vector<int>& fds) { session.add_order_fds(fds); }, [&] { session.poll_reports(); }};
    const StreamInfo info =
        stream_ticks(o, [&](const Tick& t, std::int64_t rx_ns) { session.on_tick(t, rx_ns); }, &hook);
    session.finish();
    if (info.ticks == 0) throw std::runtime_error("no ticks received");

    std::printf("data  %s: %llu ticks over %zu day(s), %s to %s\n", info.label.c_str(),
                static_cast<unsigned long long>(info.ticks), session.days(),
                format_date(ist_date(info.first_ts)).c_str(), format_date(ist_date(info.last_ts)).c_str());
    if (!info.feed_report.empty()) {
        std::printf("feed  %s\n", info.feed_report.c_str());
        std::printf("orders  %s\n", orders_label(o).c_str());
    }

    print_algo_results(session);
    print_engine(engine.get());

    const std::vector<std::string> written = write_algo_results(session, "results");
    std::printf("\nwritten: ");
    for (std::size_t i = 0; i < written.size(); ++i) std::printf("%s%s", i ? ", " : "", written[i].c_str());
    std::printf("\n");
    if (latency) report_latency(*latency);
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
