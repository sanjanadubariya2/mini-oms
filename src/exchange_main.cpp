// exchange: the simulated exchange process.
//
//   market data   replays historical bars as ticks over UDP, on line A and
//                 optionally line B, with optional random loss per line (Phase 4)
//   order entry   TCP server: each connection is a trading session whose orders
//                 fill against the market as it is when they arrive (Phase 5)
//
// Start mini_oms --feed udp first (it must be listening for market data), then:
//   ./build/exchange                               line A, orders on :31001
//   ./build/exchange --port-b 30002 --drop-a 0.05  A/B lines, 5% loss on A
//
// One thread, one loop: between ticks it serves order sessions; at each
// tick's scheduled time it publishes the tick and moves every session's market.

#include "cli.h"
#include "csv_loader.h"
#include "md_publisher.h"
#include "order_server.h"
#include "types.h"

#include <chrono>
#include <cstdio>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace oms;
using Clock = std::chrono::steady_clock;

constexpr Price kHalfSpread = 5;  // must match mini_oms's file mode for identical results

struct Options {
    std::string   data       = "data/RELIANCE_1m.csv";
    std::string   host       = "127.0.0.1";
    std::uint16_t port_a     = 30001;
    std::uint16_t port_b     = 0;
    long long     rate       = 10'000;  // ticks per second, 0 = as fast as possible
    double        drop_a     = 0.0;
    double        drop_b     = 0.0;
    long long     seed       = 1;
    std::uint16_t order_port = 31001;   // 0 = no order entry
    int           linger_sec = 5;
    FillModel     fill_model = FillModel::Book;
    BookConfig    book;
};

constexpr const char* kUsage = R"(usage: exchange [options]
market data:
  --data PATH        bars CSV to replay (default data/RELIANCE_1m.csv)
  --host IP          where to send (default 127.0.0.1)
  --port-a N         line A port (default 30001)
  --port-b N         line B port, 0 = no line B (default 0)
  --rate N           ticks per second, 0 = as fast as possible (default 10000)
  --drop-a P         chance each packet is lost on line A, 0..1 (default 0)
  --drop-b P         chance each packet is lost on line B, 0..1 (default 0)
  --seed N           random seed for the losses (default 1)
order entry:
  --order-port N     TCP port for order sessions, 0 = none (default 31001)
  --linger-sec N     after the last tick, keep answering orders until every
                     session disconnects, for at most N seconds (default 5)
)";

std::optional<Options> parse_args(int argc, char** argv) {
    Options o;
    for (int i = 1; i < argc; ++i) {
        const std::string key = argv[i];
        if (key == "-h" || key == "--help") {
            std::fputs(kUsage, stdout);
            std::fputs(cli::kBookUsage, stdout);
            return std::nullopt;
        }
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + key);
        const std::string val = argv[++i];

        if (cli::book_option(key, val, o.fill_model, o.book)) continue;
        if (key == "--data") o.data = val;
        else if (key == "--host") o.host = val;
        else if (key == "--port-a") o.port_a = cli::port(val, key);
        else if (key == "--port-b") o.port_b = cli::port(val, key, true);
        else if (key == "--rate") o.rate = cli::integer(val, key, 0, 10'000'000);
        else if (key == "--drop-a") o.drop_a = cli::probability(val, key);
        else if (key == "--drop-b") o.drop_b = cli::probability(val, key);
        else if (key == "--seed") o.seed = cli::integer(val, key, 0, 1'000'000'000'000LL);
        else if (key == "--order-port") o.order_port = cli::port(val, key, true);
        else if (key == "--linger-sec") o.linger_sec = static_cast<int>(cli::integer(val, key, 0, 3'600));
        else throw std::invalid_argument("unknown option " + key + " (try --help)");
    }
    if (o.port_b != 0 && o.port_b == o.port_a) throw std::invalid_argument("--port-b must differ from --port-a");
    return o;
}

// Serves order sessions until `until`.
void serve_until(OrderServer* server, Clock::time_point until) {
    if (!server) return;
    for (auto now = Clock::now(); now < until; now = Clock::now()) server->poll(until - now);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::optional<Options> opts = parse_args(argc, argv);
        if (!opts) return 0;
        const Options& o = *opts;

        const std::vector<Tick> ticks = bars_to_ticks(load_bars_csv(o.data), kHalfSpread);
        if (ticks.empty()) throw std::runtime_error(o.data + " has no data rows");

        std::vector<MdLineConfig> lines{{"A", o.host, o.port_a, o.drop_a}};
        if (o.port_b != 0) lines.push_back({"B", o.host, o.port_b, o.drop_b});
        MdPublisher pub(lines, static_cast<std::uint64_t>(o.seed));

        std::unique_ptr<OrderServer> server;
        if (o.order_port != 0) server = std::make_unique<OrderServer>(o.order_port, "127.0.0.1", o.fill_model, o.book);

        std::printf("market data  %zu ticks from %s to %s:%u%s at %s\n", ticks.size(), o.data.c_str(),
                    o.host.c_str(), o.port_a, o.port_b ? (" and :" + std::to_string(o.port_b)).c_str() : "",
                    o.rate ? (std::to_string(o.rate) + " ticks/s").c_str() : "full speed");
        std::printf("order entry  %s\n",
                    server ? ("tcp 127.0.0.1:" + std::to_string(o.order_port)).c_str() : "off");
        if (server) {
            std::printf("fill model   %s\n", o.fill_model == FillModel::Book
                                                  ? describe(o.book).c_str()
                                                  : "touch: every order fills in full at the touch, one engine per session");
        }
        std::fflush(stdout);

        // Pace against an absolute schedule so jitter doesn't accumulate.
        const auto start = Clock::now();
        const auto period = o.rate > 0 ? std::chrono::nanoseconds(1'000'000'000LL / o.rate) : std::chrono::nanoseconds(0);
        for (std::size_t i = 0; i < ticks.size(); ++i) {
            serve_until(server.get(), start + period * static_cast<long long>(i));
            if (server) server->poll(std::chrono::nanoseconds(0));  // orders that already arrived go first
            pub.publish(ticks[i]);
            if (server) server->on_tick(ticks[i]);
        }
        pub.end_session(ticks.back().seq);
        const double secs = std::chrono::duration<double>(Clock::now() - start).count();

        // Answer late orders until every session has disconnected.
        if (server) {
            const auto deadline = Clock::now() + std::chrono::seconds(o.linger_sec);
            while (server->stats().sessions_opened > 0 && server->sessions() > 0 && Clock::now() < deadline) {
                server->poll(std::chrono::milliseconds(50));
            }
        }

        std::printf("done: replay took %.2f s\n", secs);
        for (std::size_t i = 0; i < pub.line_count(); ++i) {
            const MdLineStats& s = pub.stats(i);
            std::printf("  line %s       sent %llu  dropped %llu  send errors %llu\n", pub.config(i).name.c_str(),
                        static_cast<unsigned long long>(s.sent), static_cast<unsigned long long>(s.dropped),
                        static_cast<unsigned long long>(s.errors));
        }
        if (server) {
            const OrderServerStats& s = server->stats();
            const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
            std::printf("  order entry  sessions %llu  orders %llu  fills %llu  rejects %llu  protocol errors %llu%s\n",
                        u(s.sessions_opened), u(s.orders), u(s.fills), u(s.rejects), u(s.protocol_errors),
                        server->sessions() ? "  (some sessions still connected at exit)" : "");
            if (const MatchingEngine* e = server->engine()) {
                const EngineStats& b = e->stats();
                std::printf("  book         trades %llu  participant shares %lld (vs synthetic depth %lld)  cancels %llu"
                            "  expired %llu  self-trade cancels %llu  orders in book at exit (incl. synthetic) %zu\n",
                            u(b.trades), static_cast<long long>(b.participant_qty),
                            static_cast<long long>(b.synthetic_qty), u(b.cancels), u(b.expired),
                            u(b.self_trade_cancels), e->book().orders());
            }
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return 0;
}
