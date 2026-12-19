// Micro-benchmarks for the order book and matching engine (Phase 1).
//
//   ./build/bench_book [--n N] [--seed S]
//
// For each operation: throughput from one timed batch (no per-op clock reads), then latency
// percentiles from a second pass that times every operation (each sample includes one
// steady_clock read, ~20-30 ns on the baseline machine). Random inputs come from SplitMix64, so the
// workload is the same on every machine and standard library.

#include "clock.h"
#include "exchange_sim.h"
#include "matching_engine.h"
#include "order_book.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

using namespace oms;

namespace {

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

constexpr Price kMid = 100'000;  // Rs 1,000.00
constexpr Price kTick = 5;

// A non-crossing resting price: bids below the mid, asks above, within `levels` ticks.
Price rest_px(SplitMix64& r, Side side, int levels) {
    const Price off = kTick * r.in(1, levels);
    return side == Side::Buy ? kMid - off : kMid + off;
}

struct Stats {
    double ns_per_op = 0;
    std::int64_t p50 = 0, p99 = 0, p999 = 0, max = 0;
};

Stats percentiles(std::vector<std::int64_t>& v, double batch_ns_per_op) {
    std::sort(v.begin(), v.end());
    const auto at = [&](double q) { return v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))]; };
    return Stats{batch_ns_per_op, at(0.50), at(0.99), at(0.999), v.back()};
}

void row(const char* name, std::size_t n, const Stats& s) {
    std::printf("| %-44s | %9zu | %8.1f | %10.2f | %6lld | %7lld | %7lld | %9lld |\n", name, n, s.ns_per_op,
                1e3 / s.ns_per_op, static_cast<long long>(s.p50), static_cast<long long>(s.p99),
                static_cast<long long>(s.p999), static_cast<long long>(s.max));
}

// Runs `op(i)` n times twice: once for throughput, once timing each call. `setup` rebuilds state.
template <typename Setup, typename Op>
Stats measure(std::size_t n, Setup setup, Op op) {
    setup();
    const std::int64_t t0 = mono_ns();
    for (std::size_t i = 0; i < n; ++i) op(i);
    const double per_op = static_cast<double>(mono_ns() - t0) / static_cast<double>(n);

    setup();
    std::vector<std::int64_t> samples(n);
    for (std::size_t i = 0; i < n; ++i) {
        const std::int64_t a = mono_ns();
        op(i);
        samples[i] = mono_ns() - a;
    }
    return percentiles(samples, per_op);
}

}  // namespace

int main(int argc, char** argv) {
    std::size_t n = 100'000;
    std::uint64_t seed = 1;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string k = argv[i];
        if (k == "--n") n = std::stoul(argv[i + 1]);
        else if (k == "--seed") seed = std::stoull(argv[i + 1]);
    }
    const int levels = 100;  // resting prices spread over 100 ticks per side

    std::printf("bench_book: n = %zu, %d price levels per side, seed %llu\n\n", n, levels,
                static_cast<unsigned long long>(seed));
    std::printf("| %-44s | %9s | %8s | %10s | %6s | %7s | %7s | %9s |\n", "operation", "ops", "ns/op", "M ops/s",
                "p50", "p99", "p99.9", "max");
    std::printf("|---|---:|---:|---:|---:|---:|---:|---:|\n");

    // Inputs, generated once.
    SplitMix64 r{seed};
    struct In { Side side; Price px; Qty qty; };
    std::vector<In> rest(n), take(n);
    for (std::size_t i = 0; i < n; ++i) {
        const Side side = r.in(0, 1) ? Side::Buy : Side::Sell;
        rest[i] = In{side, rest_px(r, side, levels), r.in(1, 100)};
        take[i] = In{r.in(0, 1) ? Side::Buy : Side::Sell, 0, r.in(1, 100)};  // avg 50: ~1-3 makers per match
    }
    std::vector<std::size_t> cancel_order(n);
    for (std::size_t i = 0; i < n; ++i) cancel_order[i] = i;
    for (std::size_t i = n - 1; i > 0; --i) std::swap(cancel_order[i], cancel_order[r.next() % (i + 1)]);

    std::pmr::unsynchronized_pool_resource pool;

    // 1. OrderBook::add: resting orders into an empty book.
    {
        std::unique_ptr<OrderBook> b;
        const Stats s = measure(
            n, [&] { b = std::make_unique<OrderBook>(n, &pool); },
            [&](std::size_t i) { b->add(1, i + 1, rest[i].side, rest[i].px, rest[i].qty); });
        row("OrderBook::add (resting, into empty book)", n, s);
    }

    // 2. OrderBook::cancel: every order, in random order.
    {
        std::unique_ptr<OrderBook> b;
        std::vector<BookId> ids(n);
        const Stats s = measure(
            n,
            [&] {
                b = std::make_unique<OrderBook>(n, &pool);
                for (std::size_t i = 0; i < n; ++i) ids[i] = b->add(1, i + 1, rest[i].side, rest[i].px, rest[i].qty);
            },
            [&](std::size_t i) { b->cancel(ids[cancel_order[i]]); });
        row("OrderBook::cancel (random order, full book)", n, s);
    }

    // 3. OrderBook::match: market orders against a book preloaded with 3n resting orders, so
    //    it never runs dry (takers remove about a third of the resting quantity in total).
    {
        std::unique_ptr<OrderBook> b;
        std::vector<BookEvent> ev;
        ev.reserve(1'024);
        const Stats s = measure(
            n,
            [&] {
                b = std::make_unique<OrderBook>(3 * n, &pool);
                for (std::size_t k = 0; k < 3 * n; ++k) {
                    const In& x = rest[k % n];
                    b->add(1, k + 1, x.side, x.px, x.qty);
                }
            },
            [&](std::size_t i) {
                ev.clear();
                b->match(take[i].side, std::nullopt, take[i].qty, 2, ev);
            });
        row("OrderBook::match (market, 1-3 makers, full book)", n, s);
    }

    // 4. MatchingEngine::add_order: the whole engine path (validation, id index, ACK,
    //    match, FILL reports to both sides, IOC remainder) with synthetic depth.
    {
        std::unique_ptr<MatchingEngine> e;
        SessionId maker = 0, taker = 0;
        std::vector<ExecReport> sink;
        sink.reserve(4'096);
        BookConfig c;
        c.capacity = 3 * n;
        c.arena_bytes = 128u << 20;
        const Stats s = measure(
            n,
            [&] {
                e = std::make_unique<MatchingEngine>(c);
                maker = e->open_session();
                taker = e->open_session();
                e->on_tick(Tick{1, 1'796'874'300'000'000'000, kMid - 5, kMid + 5, kMid, 50'000});
                for (std::size_t k = 0; k < 3 * n; ++k) {  // 3n resting: never runs dry
                    const In& x = rest[k % n];
                    Order o;
                    o.id = k + 1;
                    o.side = x.side;
                    o.type = OrderType::Limit;
                    o.qty = x.qty;
                    o.limit_px = x.px;
                    e->add_order(maker, o);
                    if ((k & 1023) == 1023) {
                        sink.clear();
                        e->poll_reports(maker, sink);
                    }
                }
                sink.clear();
                e->poll_reports(maker, sink);
            },
            [&](std::size_t i) {
                Order o;
                o.id = i + 1;
                o.side = take[i].side;
                o.type = OrderType::Market;
                o.qty = take[i].qty;
                e->add_order(taker, o);
                if ((i & 63) == 63) {  // drain the outboxes now and then, as the server does
                    sink.clear();
                    e->poll_reports(taker, sink);
                    sink.clear();
                    e->poll_reports(maker, sink);
                }
            });
        row("MatchingEngine::add_order (market, full path)", n, s);
    }

    // 4b. OrderBook::reduce (Phase 2): quantity down in place, priority kept.
    {
        std::unique_ptr<OrderBook> b;
        std::vector<BookId> ids(n);
        const Stats s = measure(
            n,
            [&] {
                b = std::make_unique<OrderBook>(n, &pool);
                for (std::size_t i = 0; i < n; ++i) ids[i] = b->add(1, i + 1, rest[i].side, rest[i].px, rest[i].qty + 1);
            },
            [&](std::size_t i) { b->reduce(ids[cancel_order[i]], 1); });
        row("OrderBook::reduce (in place, random order)", n, s);
    }

    // 4c-4e. MatchingEngine cancel / replace (Phase 2), full path: client-id lookup, book
    //        operation, report with ids and quantities. n resting orders of one session,
    //        each touched once in random order; nothing crosses.
    const auto engine_with_resting = [&](std::unique_ptr<MatchingEngine>& e, SessionId& sid,
                                         std::vector<ExecReport>& sink) {
        BookConfig c;
        c.capacity = n + 64;
        c.arena_bytes = 128u << 20;
        c.depth_levels = 0;
        e = std::make_unique<MatchingEngine>(c);
        sid = e->open_session();
        e->on_tick(Tick{1, 1'796'874'300'000'000'000, kMid - 5, kMid + 5, kMid, 50'000});
        for (std::size_t k = 0; k < n; ++k) {
            Order o;
            o.id = k + 1;
            o.side = rest[k].side;
            o.type = OrderType::Limit;
            o.qty = rest[k].qty + 1;
            o.limit_px = rest[k].px;
            e->add_order(sid, o);
            if ((k & 1023) == 1023) {
                sink.clear();
                e->poll_reports(sid, sink);
            }
        }
        sink.clear();
        e->poll_reports(sid, sink);
    };
    const auto drain = [](MatchingEngine& e, SessionId sid, std::vector<ExecReport>& sink, std::size_t i) {
        if ((i & 63) == 63) {
            sink.clear();
            e.poll_reports(sid, sink);
        }
    };
    {
        std::unique_ptr<MatchingEngine> e;
        SessionId sid = 0;
        std::vector<ExecReport> sink;
        sink.reserve(4'096);
        const Stats s = measure(
            n, [&] { engine_with_resting(e, sid, sink); },
            [&](std::size_t i) {
                e->cancel_order(sid, cancel_order[i] + 1);
                drain(*e, sid, sink, i);
            });
        row("MatchingEngine::cancel_order (full path)", n, s);
    }
    {
        std::unique_ptr<MatchingEngine> e;
        SessionId sid = 0;
        std::vector<ExecReport> sink;
        sink.reserve(4'096);
        const Stats s = measure(
            n, [&] { engine_with_resting(e, sid, sink); },
            [&](std::size_t i) {
                const std::size_t k = cancel_order[i];
                e->replace_order(sid, k + 1, rest[k].qty, rest[k].px);  // qty down by 1, same price
                drain(*e, sid, sink, i);
            });
        row("MatchingEngine::replace_order (qty down, keeps priority)", n, s);
    }
    {
        std::unique_ptr<MatchingEngine> e;
        SessionId sid = 0;
        std::vector<ExecReport> sink;
        sink.reserve(4'096);
        const Stats s = measure(
            n, [&] { engine_with_resting(e, sid, sink); },
            [&](std::size_t i) {
                const std::size_t k = cancel_order[i];
                const Price away = rest[k].side == Side::Buy ? rest[k].px - kTick : rest[k].px + kTick;
                e->replace_order(sid, k + 1, rest[k].qty + 1, away);  // one tick further out: loses priority
                drain(*e, sid, sink, i);
            });
        row("MatchingEngine::replace_order (new price, re-queued)", n, s);
    }

    // 5. Per-tick cost vs number of resting participant orders: legacy ExchangeSim scans all
    //    of them on every tick (O(R)); the book rebuilds its synthetic depth (O(levels log L))
    //    and only touches participant orders that the new prices cross.
    std::printf("\nPer-tick cost (on_tick) with R resting participant limit orders that do not cross:\n\n");
    std::printf("| %-8s | %-22s | %-22s |\n", "R", "touch: ExchangeSim ns", "book: MatchingEngine ns");
    std::printf("|---:|---:|---:|\n");
    for (const std::size_t R : {std::size_t{10}, std::size_t{1'000}, std::size_t{10'000}, std::size_t{100'000}}) {
        const std::size_t ticks = 20'000;
        ExchangeSim sim;
        sim.on_tick(Tick{1, 0, kMid - 5, kMid + 5, kMid, 1'000});
        BookConfig c;
        c.capacity = R + 64;
        c.arena_bytes = 64u << 20;
        MatchingEngine e(c);
        const SessionId s = e.open_session();
        e.on_tick(Tick{1, 0, kMid - 5, kMid + 5, kMid, 1'000});
        SplitMix64 rr{seed + R};
        for (std::size_t i = 0; i < R; ++i) {
            Order o;
            o.id = i + 1;
            o.side = rr.in(0, 1) ? Side::Buy : Side::Sell;
            o.type = OrderType::Limit;
            o.qty = 10;
            // Far from the touch (20+ ticks away) so the oscillating ticks below never cross them.
            o.limit_px = o.side == Side::Buy ? kMid - kTick * rr.in(20, 20 + levels) : kMid + kTick * rr.in(20, 20 + levels);
            sim.send_order(o);
            e.add_order(s, o);
        }
        std::vector<ExecReport> sink;
        sim.poll_reports(sink);
        e.poll_reports(s, sink);
        const auto tk = [](std::size_t i) {  // the market wiggles by one tick
            const Price m = kMid + kTick * static_cast<Price>(i % 3) - kTick;
            return Tick{i + 2, static_cast<TimestampNs>(i + 2), m - 5, m + 5, m, 1'000};
        };
        std::int64_t t0 = mono_ns();
        for (std::size_t i = 0; i < ticks; ++i) sim.on_tick(tk(i));
        const double touch_ns = static_cast<double>(mono_ns() - t0) / ticks;
        t0 = mono_ns();
        for (std::size_t i = 0; i < ticks; ++i) e.on_tick(tk(i));
        const double book_ns = static_cast<double>(mono_ns() - t0) / ticks;
        std::printf("| %8zu | %22.1f | %22.1f |\n", R, touch_ns, book_ns);
    }
    return 0;
}
