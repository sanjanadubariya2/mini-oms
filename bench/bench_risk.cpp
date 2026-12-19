// Micro-benchmarks for pre-trade risk (upgrade Phase 4).
//
//   ./build-release/bench_risk [--n N]
//
// 1. The Phase 3 RiskGate::check, copied verbatim below, against the Phase 4 check_and_reserve on
//    the same inputs: the before / after of the risk stage in one binary.
// 2. The other operations on the hot path: sync after a fill, reject paths, a replace.
// 3. ConcurrentRiskEngine: the mutex uncontended and with 2 and 4 threads.
// 4. The race that the lock prevents: check-then-act on an atomic, 4 real threads, counted.
//
// Timing as in bench_book: ns/op from one timed batch, percentiles from a second pass that reads
// the clock around each call (each sample includes one clock read).
#include "clock.h"
#include "risk.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using namespace oms;

namespace {

// ---- the Phase 3 risk gate (src/risk.cpp at f3406ac), verbatim apart from the names ----------

struct LegacyLimits {
    Qty   max_order_qty      = 1'000;
    Price max_order_notional = 20'00'000 * kPaisePerRupee;
    Qty   max_position       = 5'000;
    Price max_loss           = 50'000 * kPaisePerRupee;
};

class LegacyRiskGate {
public:
    explicit LegacyRiskGate(LegacyLimits limits) : limits_(limits) {}
    int check(const OrderIntent& intent, const MarketState& m, const PositionView& p) {
        if (!killed_ && p.total_pnl() <= -limits_.max_loss) killed_ = true;
        if (killed_) return record(6);
        if (intent.qty <= 0) return record(1);
        if (intent.type == OrderType::Limit && intent.limit_px <= 0) return record(1);
        if (!m.valid) return record(2);
        if (intent.qty > limits_.max_order_qty) return record(3);
        const Price px = intent.type == OrderType::Limit ? intent.limit_px
                         : intent.side == Side::Buy      ? m.ask
                                                         : m.bid;
        if (px * intent.qty > limits_.max_order_notional) return record(4);
        const Qty worst = intent.side == Side::Buy ? p.position + p.open_buy_qty + intent.qty
                                                   : p.position - p.open_sell_qty - intent.qty;
        if (std::llabs(worst) > limits_.max_position) return record(5);
        return record(0);
    }

private:
    int record(int r) {
        ++counts_[r];
        return r;
    }
    LegacyLimits  limits_;
    bool          killed_ = false;
    std::uint64_t counts_[7] = {};
};

// ---- timing ---------------------------------------------------------------------------------

struct Stats {
    double       ns_per_op = 0;
    std::int64_t p50 = 0, p99 = 0, p999 = 0, max = 0;
};

Stats percentiles(std::vector<std::int64_t>& v, double per_op) {
    std::sort(v.begin(), v.end());
    const auto at = [&](double q) { return v[std::min(v.size() - 1, static_cast<std::size_t>(q * static_cast<double>(v.size())))]; };
    return Stats{per_op, at(0.50), at(0.99), at(0.999), v.back()};
}

void row(const char* name, std::size_t n, const Stats& s) {
    std::printf("| %-58s | %9zu | %8.1f | %6lld | %7lld | %7lld | %9lld |\n", name, n, s.ns_per_op,
                static_cast<long long>(s.p50), static_cast<long long>(s.p99), static_cast<long long>(s.p999),
                static_cast<long long>(s.max));
}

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

MarketState market() {
    MarketState m;
    m.valid = true;
    m.bid = 129'995;
    m.ask = 130'005;
    m.last = 130'000;
    m.ts_ns = 1'000'000'000;
    return m;
}

// Limits that every benchmarked order passes (the pass path does every check), except where a
// reject path is measured.
RiskLimits pass_limits() {
    RiskLimits l;
    l.max_order_qty = 1'000;
    l.max_order_notional = 50'00'000 * kPaisePerRupee;
    l.max_long_qty = kNoLimit;
    l.max_short_qty = kNoLimit;
    l.max_gross_notional = kNoLimit;
    l.max_open_orders = kNoLimit;
    l.max_orders_per_window = kNoLimit;
    l.max_loss = kNoLimit;
    return l;
}

volatile std::int64_t g_sink = 0;  // keeps results observable

}  // namespace

int main(int argc, char** argv) {
    std::size_t n = 1'000'000;
    for (int i = 1; i + 1 < argc; i += 2) {
        if (std::string(argv[i]) == "--n") n = static_cast<std::size_t>(std::strtoull(argv[i + 1], nullptr, 10));
    }
    std::setvbuf(stdout, nullptr, _IOLBF, 0);
    const MarketState m = market();
    OrderIntent child;
    child.side = Side::Buy;
    child.type = OrderType::Market;
    child.qty = 76;  // a typical TWAP child on this data

    std::printf("| %-58s | %9s | %8s | %6s | %7s | %7s | %9s |\n", "operation", "n", "ns/op", "p50", "p99", "p99.9",
                "max");
    std::printf("|%s|%s|%s|%s|%s|%s|%s|\n", std::string(60, '-').c_str(), std::string(11, '-').c_str(),
                std::string(10, '-').c_str(), std::string(8, '-').c_str(), std::string(9, '-').c_str(),
                std::string(9, '-').c_str(), std::string(11, '-').c_str());

    // 1. Before / after. The legacy gate reads a PositionView the pipeline already had; the new
    //    engine keeps its own exposure and also records the reservation and a log entry.
    {
        LegacyLimits ll;
        ll.max_position = 1'000'000'000;
        ll.max_loss = kNoLimit;
        LegacyRiskGate legacy(ll);
        PositionView pv;
        const Stats s = measure(n, [] {}, [&](std::size_t) { g_sink = g_sink + legacy.check(child, m, pv); });
        row("Phase 3 RiskGate::check (pass)", n, s);
    }
    {
        std::unique_ptr<RiskEngine> e;
        const auto setup = [&] {
            e = std::make_unique<RiskEngine>(pass_limits());
            e->reserve(n);
        };
        const Stats s = measure(n, setup, [&](std::size_t) {
            g_sink = g_sink + e->check_and_reserve(child, 0, m, false, m.ts_ns).id;
        });
        row("Phase 4 check_and_reserve (pass: every check + reserve + log)", n, s);
    }
    {
        // With a parent order, every limit finite (the TWAP configuration).
        std::unique_ptr<RiskEngine> e;
        ParentId parent = 0;
        const auto setup = [&] {
            RiskLimits l = pass_limits();
            l.max_long_qty = 1'000'000'000;
            l.max_gross_notional = kNoLimit - 1;
            l.max_open_orders = 1'000'000'000;
            l.max_orders_per_window = 1'000'000;
            l.rate_window_ns = 1;  // never full within the window: the ring check still runs
            l.max_loss = 10'00'000 * kPaisePerRupee;
            l.max_parent_qty = kNoLimit;
            e = std::make_unique<RiskEngine>(l);
            e->reserve(n);
            parent = e->register_parent(Side::Buy, kNoLimit / 2, 0);
        };
        std::int64_t t = m.ts_ns;
        const Stats s = measure(n, setup, [&](std::size_t) {
            MarketState mm = m;
            mm.ts_ns = ++t;
            g_sink = g_sink + e->check_and_reserve(child, parent, mm, false, mm.ts_ns).id;
        });
        row("Phase 4 check_and_reserve (pass, parent + all limits finite)", n, s);
    }

    // 2. The rest of an order's life on the hot path.
    {
        std::unique_ptr<RiskEngine> e;
        std::vector<Order> orders;
        const auto setup = [&] {
            e = std::make_unique<RiskEngine>(pass_limits());
            e->reserve(n);
            orders.assign(n, Order{});
            for (std::size_t i = 0; i < n; ++i) {
                e->check_and_reserve(child, 0, m, false, m.ts_ns);
                Order& o = orders[i];
                o.qty = child.qty;
                o.cum_qty = child.qty;
                o.cum_notional = child.qty * m.ask;
                o.status = OrderStatus::Filled;
            }
        };
        const Stats s = measure(n, setup, [&](std::size_t i) { e->sync(static_cast<ReservationId>(i + 1), orders[i]); });
        row("sync: order filled -> position updated, reservation released", n, s);
    }
    {
        RiskEngine e(pass_limits());
        e.trip_kill_switch();
        const Stats s = measure(n, [] {}, [&](std::size_t) { g_sink = g_sink + static_cast<int>(e.check_and_reserve(child, 0, m, false, m.ts_ns).result); });
        row("reject: kill switch tripped (first check)", n, s);
    }
    {
        RiskLimits l = pass_limits();
        l.max_long_qty = 10;
        RiskEngine e(l);
        const Stats s = measure(n, [] {}, [&](std::size_t) { g_sink = g_sink + static_cast<int>(e.check_and_reserve(child, 0, m, false, m.ts_ns).result); });
        row("reject: long limit (most checks run first)", n, s);
    }
    {
        // A replace that adds risk (+10 shares): checks the increase and holds max(old, new).
        std::unique_ptr<RiskEngine> e;
        std::vector<Order> orders;
        OrderIntent lim = child;
        lim.type = OrderType::Limit;
        lim.limit_px = 129'990;
        const auto setup = [&] {
            e = std::make_unique<RiskEngine>(pass_limits());
            e->reserve(n);
            orders.assign(n, Order{});
            for (std::size_t i = 0; i < n; ++i) {
                e->check_and_reserve(lim, 0, m, false, m.ts_ns);
                Order& o = orders[i];
                o.type = OrderType::Limit;
                o.qty = lim.qty;
                o.limit_px = lim.limit_px;
                o.status = OrderStatus::Working;
                o.reserved = lim.qty;
            }
        };
        const Stats s = measure(n, setup, [&](std::size_t i) {
            g_sink = g_sink + static_cast<int>(e->check_and_reserve_replace(static_cast<ReservationId>(i + 1), orders[i],
                                                                         lim.qty + 10, lim.limit_px, m, false, m.ts_ns));
        });
        row("check_and_reserve_replace (+10 shares, same price)", n, s);
    }

    // 3. The lock. Each thread: check_and_reserve, then sync the order as filled (released).
    std::printf("\nConcurrentRiskEngine (one mutex), each op = check_and_reserve + sync(filled):\n");
    std::printf("| threads | ops total | wall ms | ops/s (all threads) | ns per op per thread | p50 ns | p99 ns |\n");
    std::printf("|---:|---:|---:|---:|---:|---:|---:|\n");
    for (const int threads : {1, 2, 4}) {
        const std::size_t per = n / 4;
        ConcurrentRiskEngine shared(pass_limits());
        shared.with_lock([&](RiskEngine& e) {
            e.reserve(per * static_cast<std::size_t>(threads) + 16);
            return 0;
        });
        std::vector<std::vector<std::int64_t>> lat(static_cast<std::size_t>(threads));
        std::atomic<int> ready{0};
        const auto work = [&](int t) {
            std::vector<std::int64_t>& mine = lat[static_cast<std::size_t>(t)];
            mine.resize(per);
            Order o;
            o.qty = child.qty;
            o.cum_qty = child.qty;
            o.cum_notional = child.qty * m.ask;
            o.status = OrderStatus::Filled;
            ready.fetch_add(1);
            while (ready.load() < threads) {
            }
            for (std::size_t i = 0; i < per; ++i) {
                const std::int64_t a = mono_ns();
                const RiskDecision d = shared.check_and_reserve(child, 0, m, false, m.ts_ns);
                shared.sync(d.id, o);
                mine[i] = mono_ns() - a;
            }
        };
        const std::int64_t t0 = mono_ns();
        std::vector<std::thread> pool;
        for (int t = 0; t < threads; ++t) pool.emplace_back(work, t);
        for (std::thread& th : pool) th.join();
        const double wall = static_cast<double>(mono_ns() - t0);
        std::vector<std::int64_t> all;
        for (auto& v : lat) all.insert(all.end(), v.begin(), v.end());
        const Stats s = percentiles(all, 0);
        const double total = static_cast<double>(per) * threads;
        std::printf("| %d | %.0f | %.1f | %.2e | %.1f | %lld | %lld |\n", threads, total, wall / 1e6, total / (wall / 1e9),
                    wall / static_cast<double>(per), static_cast<long long>(s.p50), static_cast<long long>(s.p99));
        const bool ok = shared.with_lock([](RiskEngine& e) { return e.check_invariants(); });
        if (!ok) std::printf("  INVARIANTS BROKEN\n");
    }

    // 4. Check-then-act on one atomic, 4 threads, limit 1,000 in steps of 300: how often is it exceeded?
    {
        constexpr int kThreads = 4;
        const std::size_t per = n / 4;
        const Qty kLimit = 1'000, kQty = 300;  // three fit, a fourth must not
        std::atomic<Qty> reserved{0};
        std::atomic<std::uint64_t> over{0}, approved{0};
        std::atomic<Qty> worst{0};
        std::atomic<int> ready{0};
        const auto work = [&] {
            ready.fetch_add(1);
            while (ready.load() < kThreads) {
            }
            for (std::size_t i = 0; i < per; ++i) {
                if (reserved.load() + kQty <= kLimit) {  // check...
                    const Qty now = reserved.fetch_add(kQty) + kQty;  // ...then act
                    approved.fetch_add(1, std::memory_order_relaxed);
                    if (now > kLimit) over.fetch_add(1, std::memory_order_relaxed);
                    Qty w = worst.load();
                    while (now > w && !worst.compare_exchange_weak(w, now)) {
                    }
                    reserved.fetch_sub(kQty);  // the order completes
                }
            }
        };
        std::vector<std::thread> pool;
        for (int t = 0; t < kThreads; ++t) pool.emplace_back(work);
        for (std::thread& th : pool) th.join();
        std::printf("\natomic check-then-act, %d threads x %zu attempts, limit %lld in steps of %lld:\n", kThreads, per,
                    static_cast<long long>(kLimit), static_cast<long long>(kQty));
        std::printf("  approved %llu, approvals that took the total over the limit %llu, highest total %lld\n",
                    static_cast<unsigned long long>(approved.load()), static_cast<unsigned long long>(over.load()),
                    static_cast<long long>(worst.load()));
        std::printf("  (the same loop through ConcurrentRiskEngine cannot exceed it: test_risk, "
                    "test_concurrent_threads_never_exceed_limits)\n");
    }
    return g_sink == 42 ? 1 : 0;
}
