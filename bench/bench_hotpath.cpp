// Upgrade Phase 9: micro-benchmarks for the hot-path stages that no other benchmark isolates.
//
//   ./build-release/bench_hotpath [--n N] [--seed S]
//
// Each row: ns/op from one timed batch (no per-op clock reads), then p50 / p99 / p99.9 / max from a
// second pass that times every call (each sample includes one steady_clock read, ~20-30 ns here).
// Results the compiler could otherwise discard go through keep() (an empty asm statement that
// claims to read the value), and every operation also changes state that is read afterwards.
// Inputs come from SplitMix64: the same workload on every machine and standard library.

#include "clock.h"
#include "csv_loader.h"
#include "feed_handler.h"
#include "matching_engine.h"
#include "md_protocol.h"
#include "oms.h"
#include "order_protocol.h"
#include "strategy.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

using namespace oms;

namespace {

template <typename T>
inline void keep(const T& v) {
    asm volatile("" : : "r,m"(v) : "memory");
}

struct SplitMix64 {
    std::uint64_t s;
    std::uint64_t next() {
        std::uint64_t z = (s += 0x9E37'79B9'7F4A'7C15ull);
        z = (z ^ (z >> 30)) * 0xBF58'476D'1CE4'E5B9ull;
        z = (z ^ (z >> 27)) * 0x94D0'49BB'1331'11EBull;
        return z ^ (z >> 31);
    }
    std::int64_t in(std::int64_t lo, std::int64_t hi) {
        return lo + static_cast<std::int64_t>(next() % static_cast<std::uint64_t>(hi - lo + 1));
    }
};

constexpr Price kMid = 100'000;
constexpr TimestampNs kT0 = 1'796'875'200'000'000'000;  // 2026-12-10 09:30 IST

struct Stats {
    double ns_per_op = 0;
    std::int64_t p50 = 0, p99 = 0, p999 = 0, max = 0;
};

template <typename Setup, typename Op>
Stats measure(std::size_t n, Setup setup, Op op) {
    setup();
    for (std::size_t i = 0; i < std::min<std::size_t>(n / 10, 10'000); ++i) op(i);  // warm-up
    setup();
    const std::int64_t t0 = mono_ns();
    for (std::size_t i = 0; i < n; ++i) op(i);
    const double per_op = static_cast<double>(mono_ns() - t0) / static_cast<double>(n);
    setup();
    std::vector<std::int64_t> v(n);
    for (std::size_t i = 0; i < n; ++i) {
        const std::int64_t a = mono_ns();
        op(i);
        v[i] = mono_ns() - a;
    }
    std::sort(v.begin(), v.end());
    const auto at = [&](double q) { return v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))]; };
    return Stats{per_op, at(0.50), at(0.99), at(0.999), v.back()};
}

void row(const char* name, std::size_t n, const Stats& s) {
    std::printf("| %-52s | %8zu | %8.1f | %6lld | %7lld | %7lld | %9lld |\n", name, n, s.ns_per_op,
                static_cast<long long>(s.p50), static_cast<long long>(s.p99), static_cast<long long>(s.p999),
                static_cast<long long>(s.max));
}

// A synthetic tick stream: the mid walks by 0 or +-1 tick, volume varies per bar. NOT like the
// replay (its 1-minute closes move a median 8 ticks; only 10% do not move): with 5 levels a side
// at one-tick spacing, consecutive synthetic books share most prices here and few in the replay.
// Phase 9 lesson: reusing emptied price levels was 39-45% faster on this stream and slower on the
// recorded one, so it was rejected (docs/PERFORMANCE.md, results/phase9/rejected_level_reuse.patch).
std::vector<Tick> walk(std::size_t n, SplitMix64& r) {
    std::vector<Tick> t(n);
    Price mid = kMid;
    for (std::size_t i = 0; i < n; ++i) {
        mid += 5 * r.in(-1, 1);
        t[i] = Tick{i + 1, kT0 + static_cast<TimestampNs>(i) * 60'000'000'000, mid - 5, mid + 5, mid,
                    static_cast<std::uint32_t>(r.in(5'000, 150'000))};
    }
    return t;
}

// The recorded ticks (bars_to_ticks, half spread 5 paise, as mini_oms), tiled to n, each copy
// 7 days later with continuing sequence numbers. Empty if the file cannot be read.
std::vector<Tick> recorded(std::size_t n, const std::string& path) {
    std::vector<Tick> day;
    try {
        day = bars_to_ticks(load_bars_csv(path), 5);
    } catch (const std::exception&) {
        return {};
    }
    if (day.empty()) return {};
    std::vector<Tick> t(n);
    for (std::size_t i = 0; i < n; ++i) {
        t[i] = day[i % day.size()];
        t[i].seq = i + 1;
        t[i].ts_ns += static_cast<TimestampNs>(i / day.size()) * 7 * 86'400 * 1'000'000'000LL;
    }
    return t;
}

}  // namespace

int main(int argc, char** argv) {
    std::size_t n = 200'000;
    std::uint64_t seed = 1;
    std::string data = "data/RELIANCE_1m.csv";
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string k = argv[i];
        if (k == "--n") n = std::stoul(argv[i + 1]);
        else if (k == "--seed") seed = std::stoull(argv[i + 1]);
        else if (k == "--data") data = argv[i + 1];
    }
    SplitMix64 r{seed};
    const std::vector<Tick> ticks = walk(n, r);
    const std::vector<Tick> real = recorded(n, data);
    if (real.empty()) std::fprintf(stderr, "bench_hotpath: %s not readable: recorded-tick rows skipped\n", data.c_str());

    std::printf("bench_hotpath: n = %zu, seed %llu\n\n", n, static_cast<unsigned long long>(seed));
    std::printf("| %-52s | %8s | %8s | %6s | %7s | %7s | %9s |\n", "operation", "ops", "ns/op", "p50", "p99",
                "p99.9", "max");
    std::printf("|---|---:|---:|---:|---:|---:|---:|\n");

    // 1. The exchange's per-tick synthetic-depth refresh (book model defaults: 5 levels a side).
    //    a) no participant orders; b) 100 participant orders resting 10-60 ticks away (never
    //    crossed, so every tick does the same work as a), with deeper price maps).
    for (const bool use_real : {false, true})
    for (const int resting : {0, 100}) {
        if (use_real && real.empty()) continue;
        const std::vector<Tick>& tk = use_real ? real : ticks;
        const Price mid0 = tk[0].last;
        std::unique_ptr<MatchingEngine> e;
        const Stats s = measure(
            n,
            [&] {
                BookConfig c;
                c.arena_bytes = 4u << 20;
                e = std::make_unique<MatchingEngine>(c);
                const SessionId sid = e->open_session();
                e->on_tick(tk[0]);
                SplitMix64 q{seed + 7};
                for (int k = 0; k < resting; ++k) {
                    Order o;
                    o.id = static_cast<OrderId>(k + 1);
                    o.side = k % 2 ? Side::Buy : Side::Sell;
                    o.type = OrderType::Limit;
                    o.qty = 100;
                    const Price off = 5 * q.in(400, 1'200);  // far from any price the walk reaches
                    o.limit_px = o.side == Side::Buy ? mid0 - off : mid0 + off;
                    e->add_order(sid, o);
                }
            },
            [&](std::size_t i) { e->on_tick(tk[i]); });
        keep(e->stats());
        const char* label = !use_real ? (resting ? "MatchingEngine::on_tick, walk 0/+-1, +100 resting"
                                                 : "MatchingEngine::on_tick (refresh 5+5), walk 0/+-1")
                                      : (resting ? "MatchingEngine::on_tick, recorded ticks, +100 resting"
                                                 : "MatchingEngine::on_tick (refresh 5+5), recorded ticks");
        row(label, n, s);
    }

    // 2. Order-entry wire format: encode, then decode, a NewOrder (31 bytes).
    {
        std::vector<Order> orders(1'024);
        for (std::size_t i = 0; i < orders.size(); ++i) {
            orders[i].id = i + 1;
            orders[i].side = i % 2 ? Side::Buy : Side::Sell;
            orders[i].type = OrderType::Limit;
            orders[i].qty = r.in(1, 1'000);
            orders[i].limit_px = kMid + 5 * r.in(-10, 10);
        }
        const Stats s = measure(
            n, [] {},
            [&](std::size_t i) {
                const NewOrderMsg m = encode_new_order(orders[i & 1'023]);
                const Order back = decode_new_order(MsgView{OeType::NewOrder, reinterpret_cast<const unsigned char*>(&m), sizeof m});
                keep(back);
            });
        row("encode + decode NewOrder (31 B)", n, s);
    }

    // 3. Exec reports through the byte stream: append to a send buffer, feed the bytes to a
    //    StreamDecoder in 1,460-byte segments (a TCP MSS), take each message out and decode it.
    {
        std::vector<ExecReport> reps(1'024);
        for (std::size_t i = 0; i < reps.size(); ++i) {
            ExecReport& x = reps[i];
            x.type = ExecType::Fill;
            x.order_id = i + 1;
            x.last_qty = 100;
            x.last_px = kMid;
            x.ts_ns = kT0;
            x.leaves_qty = 0;
            x.exch_order_id = i + 1;
            x.exec_id = i + 1;
            x.cum_qty = 100;
            x.order_qty = 100;
            x.limit_px = kMid;
        }
        std::vector<unsigned char> wire;
        wire.reserve(n * sizeof(ExecReportMsg) + 64);
        for (std::size_t i = 0; i < n; ++i) append_report(reps[i & 1'023], wire);
        std::unique_ptr<StreamDecoder> d;
        std::size_t fed = 0;
        Qty sum = 0;
        const Stats s = measure(
            n,
            [&] {
                d = std::make_unique<StreamDecoder>();
                fed = 0;
            },
            [&](std::size_t) {
                std::optional<MsgView> m = d->next();
                while (!m) {  // need more bytes: one segment
                    const std::size_t k = std::min<std::size_t>(1'460, wire.size() - fed);
                    d->feed(wire.data() + fed, k);
                    fed += k;
                    m = d->next();
                }
                sum += decode_exec_report(*m).cum_qty;
            });
        keep(sum);
        row("StreamDecoder next + decode ExecReport (86 B, MSS feed)", n, s);
    }

    // 4. Market data: build a 48-byte packet, then validate and decode it (the receive side).
    {
        Price sum = 0;
        const Stats s = measure(
            n, [] {},
            [&](std::size_t i) {
                const MdPacket p = make_tick_packet(ticks[i]);
                keep(p);
                const std::optional<MdPacket> back = decode_md(&p, sizeof p);
                sum += back ? back->tick.bid : 0;
            });
        keep(sum);
        row("make_tick_packet + decode_md (48 B)", n, s);
    }

    // 5. FeedHandler::on_tick: sequence check, price validation, market state update.
    {
        std::unique_ptr<FeedHandler> f;
        const Stats s = measure(
            n, [&] { f = std::make_unique<FeedHandler>(); }, [&](std::size_t i) { keep(f->on_tick(ticks[i])); });
        keep(f->state());
        row("FeedHandler::on_tick", n, s);
    }

    // 6. Strategy decision: TWAP, 66 five-minute steps, on every tick (no order most ticks).
    {
        std::vector<ScheduleStep> steps;
        for (int k = 0; k < 66; ++k) steps.push_back(ScheduleStep{9 * 3600 + 1800 + 300 * k, 5'000 * (k + 1) / 66});
        std::unique_ptr<ScheduleStrategy> st;
        MarketState m;
        m.valid = true;
        PositionView pv;
        std::uint64_t orders = 0;
        const Stats s = measure(
            n, [&] { st = std::make_unique<ScheduleStrategy>(Side::Buy, steps, 15 * 3600, 500); },
            [&](std::size_t i) {
                m.ts_ns = kT0 + static_cast<TimestampNs>(i % 19'800) * 1'000'000'000;  // within the window
                m.bid = ticks[i].bid;
                m.ask = ticks[i].ask;
                m.last = ticks[i].last;
                const std::optional<OrderIntent> it = st->on_market(m, pv);
                if (it) {
                    ++orders;
                    pv.filled_buy_qty += it->qty;  // as if it filled at once: keeps the schedule moving
                    if (pv.filled_buy_qty >= 5'000) pv.filled_buy_qty = 0;
                }
            });
        keep(orders);
        row("ScheduleStrategy::on_market (TWAP, 66 steps)", n, s);
    }

    // 7. OMS order lifecycle: new order, ACK, then two partial fills (4 calls per order).
    {
        std::unique_ptr<OMS> o;
        OrderIntent in;
        in.side = Side::Buy;
        in.type = OrderType::Limit;
        in.qty = 200;
        in.limit_px = kMid;
        ExecId exec = 0;
        const std::size_t orders = n / 4;
        const Stats s = measure(
            orders,
            [&] {
                o = std::make_unique<OMS>();
                o->reserve(orders + 16, 2 * orders + 16);
                exec = 0;
            },
            [&](std::size_t i) {
                const Order& ord = o->on_new_order(in, kT0 + static_cast<TimestampNs>(i));
                const OrderId id = ord.id;
                ExecReport x;
                x.order_id = id;
                x.exch_order_id = id;
                x.ts_ns = kT0;
                x.order_qty = 200;
                x.limit_px = kMid;
                x.type = ExecType::Ack;
                x.leaves_qty = 200;
                x.exec_id = ++exec;
                o->on_exec_report(x);
                x.type = ExecType::Fill;
                x.last_px = kMid;
                for (const Qty cum : {Qty{100}, Qty{200}}) {
                    x.last_qty = 100;
                    x.cum_qty = cum;
                    x.leaves_qty = 200 - cum;
                    x.exec_id = ++exec;
                    o->on_exec_report(x);
                }
            });
        keep(o->stats());
        if (o->stats().anomalies != 0) std::printf("OMS anomalies: the benchmark's reports are wrong\n");
        row("OMS: new order + ACK + 2 fills (per order)", orders, s);
    }
    return 0;
}
