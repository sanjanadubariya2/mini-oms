// exchange: the simulated exchange process.
//
//   market data   replays historical bars as ticks over UDP, on line A and
//                 optionally line B, with optional random loss per line (Phase 4)
//   order entry   TCP server: each connection is a trading session whose orders
//                 fill against the market as it is when they arrive (Phase 5)
//
//   md recovery   TCP retransmission + snapshot server over the last N ticks (Phase 3)
//
// Start mini_oms --feed udp first (it must be listening for market data), then:
//   ./build/exchange                               line A, orders on :31001
//   ./build/exchange --port-b 30002 --drop-a 0.05  A/B lines, 5% loss on A
//   ./build/exchange --mcast-a 239.255.42.1 --mcast-b 239.255.42.2 --port-b 30002
//                                                  the same lines as multicast groups
//
// One thread, one loop: between ticks it serves order sessions and recovery requests; at
// each tick's scheduled time it records the tick for recovery, publishes it, and moves
// every session's market.

#include "cli.h"
#include "csv_loader.h"
#include "md_publisher.h"
#include "md_recovery.h"
#include "order_server.h"
#include "types.h"
#include "udp.h"

#include <algorithm>
#include <chrono>
#include <ctime>
#include <cstdio>
#include <exception>
#include <memory>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace oms;
using Clock = std::chrono::steady_clock;


struct Options {
    std::string   data       = "data/RELIANCE_1m.csv";
    BarStamp      bar_stamp  = BarStamp::Open;
    SpreadModel   spread;                      // Phase 8: must match mini_oms's for identical quotes
    std::string   host       = "127.0.0.1";
    std::uint16_t port_a     = 30001;
    std::uint16_t port_b     = 0;
    long long     rate       = 10'000;  // ticks per second, 0 = as fast as possible
    double        drop_a     = 0.0;
    double        drop_b     = 0.0;
    long long     seed       = 1;
    std::uint16_t order_port = 31001;   // 0 = no order entry
    int           linger_sec = 5;
    std::string   mcast_a;              // non-empty: line A is this multicast group
    std::string   mcast_b;
    std::string   mcast_iface = "127.0.0.1";
    std::uint16_t recovery_port = 31002;  // 0 = no md recovery service
    long long     retransmit_window = 65'536;
    bool          cancel_on_disconnect = true;
    std::vector<long long> drop_orders_at;  // tick indexes at which every order connection is cut
    FillModel     fill_model = FillModel::Book;
    BookConfig    book;
};

constexpr const char* kUsage = R"(usage: exchange [options]
market data:
  --data PATH        bars CSV to replay (default data/RELIANCE_1m.csv)
  --bar-stamp S      open | close: stamp each bar's tick at its start (default) or its end
  --half-spread N    synthetic half spread in paise (default 5)
  --spread-range-pct N  half spread from N % of half the bar's range, at least --half-spread
  --host IP          where to send (default 127.0.0.1)
  --port-a N         line A port (default 30001)
  --port-b N         line B port, 0 = no line B (default 0)
  --rate N           ticks per second, 0 = as fast as possible (default 10000)
  --drop-a P         chance each packet is lost on line A, 0..1 (default 0)
  --drop-b P         chance each packet is lost on line B, 0..1 (default 0)
  --seed N           random seed for the losses (default 1)
  --mcast-a GROUP    send line A to this multicast group (e.g. 239.255.42.1)
  --mcast-b GROUP    send line B to this multicast group
  --mcast-iface IP   interface for multicast (default 127.0.0.1: stays on this machine)
  --recovery-port N  TCP retransmission/snapshot service, 0 = none (default 31002)
  --retransmit-window N  ticks kept for retransmission (default 65536)
order entry:
  --order-port N     TCP port for order sessions, 0 = none (default 31001)
  --cancel-on-disconnect 0|1  cancel a session's resting orders when it drops (default 1)
  --drop-orders-at LIST  fault injection: cut every order connection just before these
                     tick numbers (comma-separated, 1-based), e.g. 400,1200
  --linger-sec N     after the last tick, keep serving until every session and
                     recovery client has been gone for 0.5 s, at most N s (default 5)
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
        else if (key == "--bar-stamp") o.bar_stamp = parse_bar_stamp(val);
        else if (key == "--half-spread") o.spread.half_spread = cli::integer(val, key, 0, 100'000);
        else if (key == "--spread-range-pct") o.spread.range_pct = cli::integer(val, key, 0, 1'000);
        else if (key == "--host") o.host = val;
        else if (key == "--port-a") o.port_a = cli::port(val, key);
        else if (key == "--port-b") o.port_b = cli::port(val, key, true);
        else if (key == "--rate") o.rate = cli::integer(val, key, 0, 10'000'000);
        else if (key == "--drop-a") o.drop_a = cli::probability(val, key);
        else if (key == "--drop-b") o.drop_b = cli::probability(val, key);
        else if (key == "--seed") o.seed = cli::integer(val, key, 0, 1'000'000'000'000LL);
        else if (key == "--order-port") o.order_port = cli::port(val, key, true);
        else if (key == "--linger-sec") o.linger_sec = static_cast<int>(cli::integer(val, key, 0, 3'600));
        else if (key == "--mcast-a") o.mcast_a = val;
        else if (key == "--mcast-b") o.mcast_b = val;
        else if (key == "--mcast-iface") o.mcast_iface = val;
        else if (key == "--recovery-port") o.recovery_port = cli::port(val, key, true);
        else if (key == "--retransmit-window") o.retransmit_window = cli::integer(val, key, 1, 100'000'000);
        else if (key == "--cancel-on-disconnect") o.cancel_on_disconnect = cli::integer(val, key, 0, 1) == 1;
        else if (key == "--drop-orders-at") {
            std::size_t from = 0;
            while (from <= val.size()) {
                const std::size_t comma = std::min(val.find(',', from), val.size());
                o.drop_orders_at.push_back(cli::integer(val.substr(from, comma - from), key, 1, 100'000'000));
                from = comma + 1;
            }
        }
        else throw std::invalid_argument("unknown option " + key + " (try --help)");
    }
    if (o.port_b != 0 && o.port_b == o.port_a) throw std::invalid_argument("--port-b must differ from --port-a");
    if (!o.mcast_a.empty() && !UdpSocket::is_multicast(o.mcast_a)) throw std::invalid_argument("--mcast-a needs a 224.0.0.0/4 group");
    if (!o.mcast_b.empty() && !UdpSocket::is_multicast(o.mcast_b)) throw std::invalid_argument("--mcast-b needs a 224.0.0.0/4 group");
    if (!o.mcast_b.empty() && o.port_b == 0) throw std::invalid_argument("--mcast-b needs --port-b");
    return o;
}

// Both TCP services in one wait.
struct Servers {
    OrderServer*        orders = nullptr;
    MdRecoveryServer*   recovery = nullptr;
    std::vector<pollfd> fds;

    void poll(std::chrono::nanoseconds timeout) {
        if (!orders && !recovery) {
            if (timeout.count() > 0) {
                const timespec ts{static_cast<time_t>(timeout.count() / 1'000'000'000), static_cast<long>(timeout.count() % 1'000'000'000)};
                ::nanosleep(&ts, nullptr);
            }
            return;
        }
        fds.clear();
        if (orders) orders->append_fds(fds);
        const std::size_t split = fds.size();
        if (recovery) recovery->append_fds(fds);
        const auto ns = std::max<long long>(0, timeout.count());
        const timespec ts{static_cast<time_t>(ns / 1'000'000'000), static_cast<long>(ns % 1'000'000'000)};
        if (::ppoll(fds.data(), fds.size(), &ts, nullptr) < 0) {
            for (pollfd& p : fds) p.revents = 0;  // EINTR: still run the timers
        }
        if (orders) orders->handle(fds.data(), split);  // also runs heartbeats / dead-peer checks
        if (recovery) recovery->handle(fds.data() + split, fds.size() - split);
    }
    void serve_until(Clock::time_point until) {
        for (auto now = Clock::now(); now < until; now = Clock::now()) poll(until - now);
    }
    std::size_t clients() const {
        return (orders ? orders->sessions() : 0) + (recovery ? recovery->clients() : 0);
    }
};

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::optional<Options> opts = parse_args(argc, argv);
        if (!opts) return 0;
        const Options& o = *opts;

        SpreadModel spread = o.spread;
        spread.tick_size = o.book.tick_size;
        const std::vector<Tick> ticks = bars_to_ticks(load_bars_csv(o.data), spread, o.bar_stamp);
        if (ticks.empty()) throw std::runtime_error(o.data + " has no data rows");

        const auto line = [&](const char* name, std::uint16_t port, double drop, const std::string& group) {
            MdLineConfig c;
            c.name = name;
            c.host = group.empty() ? o.host : group;
            c.port = port;
            c.drop_prob = drop;
            if (!group.empty()) c.mcast_iface = o.mcast_iface;
            return c;
        };
        std::vector<MdLineConfig> lines{line("A", o.port_a, o.drop_a, o.mcast_a)};
        if (o.port_b != 0) lines.push_back(line("B", o.port_b, o.drop_b, o.mcast_b));
        MdPublisher pub(lines, static_cast<std::uint64_t>(o.seed));

        std::unique_ptr<OrderServer> server;
        if (o.order_port != 0) {
            OrderServerConfig sc;
            sc.model = o.fill_model;
            sc.book = o.book;
            sc.cancel_on_disconnect = o.cancel_on_disconnect;
            server = std::make_unique<OrderServer>(o.order_port, sc);
        }
        std::unique_ptr<MdRecoveryServer> recovery;
        if (o.recovery_port != 0) {
            recovery = std::make_unique<MdRecoveryServer>(o.recovery_port, static_cast<std::size_t>(o.retransmit_window));
        }
        Servers servers{server.get(), recovery.get(), {}};

        std::printf("market data  %zu ticks from %s to %s:%u%s at %s\n", ticks.size(), o.data.c_str(),
                    lines[0].host.c_str(), o.port_a,
                    o.port_b ? (" and " + lines.back().host + ":" + std::to_string(o.port_b)).c_str() : "",
                    o.rate ? (std::to_string(o.rate) + " ticks/s").c_str() : "full speed");
        std::printf("md recovery  %s\n", recovery ? ("tcp 127.0.0.1:" + std::to_string(o.recovery_port) + ", last " +
                                                     std::to_string(o.retransmit_window) + " ticks").c_str()
                                                  : "off");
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
            servers.serve_until(start + period * static_cast<long long>(i));
            servers.poll(std::chrono::nanoseconds(0));  // orders that already arrived go first
            if (server && std::find(o.drop_orders_at.begin(), o.drop_orders_at.end(), static_cast<long long>(i + 1)) !=
                              o.drop_orders_at.end()) {
                std::printf("fault        tick %zu: cut %zu order connection(s)\n", i + 1, server->drop_connections());
                std::fflush(stdout);
            }
            if (recovery) recovery->record(ticks[i]);  // retransmittable before anyone can miss it
            pub.publish(ticks[i]);
            if (server) server->on_tick(ticks[i]);
        }
        pub.end_session(ticks.back().seq);
        const double secs = std::chrono::duration<double>(Clock::now() - start).count();

        // Answer late orders and recovery requests until every client has been gone for a
        // quiet period (B6: a client between reconnects, or between trading days, has no
        // connection for a moment; exiting at the first zero would strand it).
        if (server || recovery) {
            const auto deadline = Clock::now() + std::chrono::seconds(o.linger_sec);
            const auto quiet = std::chrono::milliseconds(500);
            auto empty_since = Clock::now();
            while (Clock::now() < deadline) {
                servers.poll(std::chrono::milliseconds(20));
                if (servers.clients() > 0) {
                    empty_since = Clock::now();
                } else if (Clock::now() - empty_since >= quiet) {
                    break;
                }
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
            std::printf("  sessions     logons %llu  resumes %llu  unknown %llu  replayed reports %llu  duplicate ids %llu"
                        "  status requests %llu  dead peers %llu  cancel-on-disconnect %llu\n",
                        u(s.logons), u(s.resumes), u(s.unknown_session_logons), u(s.replayed_reports),
                        u(s.duplicate_orders), u(s.status_requests), u(s.dead_peers), u(s.cod_cancels));
            if (const MatchingEngine* e = server->engine()) {
                const EngineStats& b = e->stats();
                std::printf("  book         trades %llu  participant shares %lld (vs synthetic depth %lld)  cancels %llu"
                            "  expired %llu  self-trade cancels %llu  orders in book at exit (incl. synthetic) %zu\n",
                            u(b.trades), static_cast<long long>(b.participant_qty),
                            static_cast<long long>(b.synthetic_qty), u(b.cancels), u(b.expired),
                            u(b.self_trade_cancels), e->book().orders());
            }
        }
        if (recovery) {
            const MdRecoveryServerStats& r = recovery->stats();
            const auto u = [](std::uint64_t v) { return static_cast<unsigned long long>(v); };
            std::printf("  md recovery  connections %llu  retransmit requests %llu  ticks resent %llu  out of window %llu"
                        "  too large %llu  snapshots %llu\n",
                        u(r.connections), u(r.retransmit_requests), u(r.ticks_resent), u(r.out_of_window),
                        u(r.too_large), u(r.snapshots));
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return 0;
}
