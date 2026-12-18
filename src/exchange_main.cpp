// exchange: the market-data half of the simulated exchange (Phase 4).
// Replays historical bars as ticks over UDP, on line A and optionally line B,
// with optional random packet loss per line.
//
// Start mini_oms --feed udp first (it must be listening), then:
//   ./build/exchange                               line A only, no loss
//   ./build/exchange --port-b 30002 --drop-a 0.05  A/B lines, 5% loss on A
//
// Phase 5 adds the order-entry half: a TCP server that fills orders.

#include "cli.h"
#include "csv_loader.h"
#include "md_publisher.h"
#include "types.h"

#include <chrono>
#include <cstdio>
#include <exception>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace oms;

constexpr Price kHalfSpread = 5;  // must match mini_oms's file mode for identical results

struct Options {
    std::string   data   = "data/RELIANCE_1m.csv";
    std::string   host   = "127.0.0.1";
    std::uint16_t port_a = 30001;
    std::uint16_t port_b = 0;
    long long     rate   = 10'000;  // ticks per second, 0 = as fast as possible
    double        drop_a = 0.0;
    double        drop_b = 0.0;
    long long     seed   = 1;
};

constexpr const char* kUsage = R"(usage: exchange [options]
  --data PATH      bars CSV to replay (default data/RELIANCE_1m.csv)
  --host IP        where to send (default 127.0.0.1)
  --port-a N       line A port (default 30001)
  --port-b N       line B port, 0 = no line B (default 0)
  --rate N         ticks per second, 0 = as fast as possible (default 10000)
  --drop-a P       chance each packet is lost on line A, 0..1 (default 0)
  --drop-b P       chance each packet is lost on line B, 0..1 (default 0)
  --seed N         random seed for the losses (default 1)
)";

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

        if (key == "--data") o.data = val;
        else if (key == "--host") o.host = val;
        else if (key == "--port-a") o.port_a = cli::port(val, key);
        else if (key == "--port-b") o.port_b = cli::port(val, key, true);
        else if (key == "--rate") o.rate = cli::integer(val, key, 0, 10'000'000);
        else if (key == "--drop-a") o.drop_a = cli::probability(val, key);
        else if (key == "--drop-b") o.drop_b = cli::probability(val, key);
        else if (key == "--seed") o.seed = cli::integer(val, key, 0, 1'000'000'000'000LL);
        else throw std::invalid_argument("unknown option " + key + " (try --help)");
    }
    if (o.port_b != 0 && o.port_b == o.port_a) throw std::invalid_argument("--port-b must differ from --port-a");
    return o;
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

        std::printf("replaying %zu ticks from %s to %s:%u%s at %s\n", ticks.size(), o.data.c_str(), o.host.c_str(),
                    o.port_a, o.port_b ? (" and :" + std::to_string(o.port_b)).c_str() : "",
                    o.rate ? (std::to_string(o.rate) + " ticks/s").c_str() : "full speed");

        // Pace against an absolute schedule so sleep jitter doesn't accumulate.
        using Clock = std::chrono::steady_clock;
        const auto start = Clock::now();
        const auto period = o.rate > 0 ? std::chrono::nanoseconds(1'000'000'000LL / o.rate) : std::chrono::nanoseconds(0);
        for (std::size_t i = 0; i < ticks.size(); ++i) {
            if (o.rate > 0) std::this_thread::sleep_until(start + period * static_cast<long long>(i));
            pub.publish(ticks[i]);
        }
        pub.end_session(ticks.back().seq);
        const double secs = std::chrono::duration<double>(Clock::now() - start).count();

        std::printf("done in %.2f s\n", secs);
        for (std::size_t i = 0; i < pub.line_count(); ++i) {
            const MdLineStats& s = pub.stats(i);
            std::printf("  line %s  sent %llu  dropped %llu  send errors %llu\n", pub.config(i).name.c_str(),
                        static_cast<unsigned long long>(s.sent), static_cast<unsigned long long>(s.dropped),
                        static_cast<unsigned long long>(s.errors));
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 1;
    }
    return 0;
}
