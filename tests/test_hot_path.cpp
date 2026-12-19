// Proves the hot path doesn't touch the heap: this executable replaces the
// global operator new with one that counts calls, warms a pipeline up, then
// checks that thousands more ticks (with orders, fills and latency recording)
// allocate nothing at all.
//
// Heap allocation is avoided on hot paths because malloc can take a lock,
// touch new pages, or wander into the kernel: rare but large latency spikes.

#include "check.h"

#include <sys/resource.h>
#include "latency.h"
#include "matching_engine.h"
#include "pipeline.h"
#include "prefault.h"
#include "strategy.h"
#include "time_util.h"

#include <cstdlib>
#include <new>
#include <vector>

namespace {
std::size_t g_allocations = 0;
}

void* operator new(std::size_t n) {
    ++g_allocations;
    if (void* p = std::malloc(n == 0 ? 1 : n)) return p;
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

namespace {

using namespace oms;

constexpr std::int64_t kMidnight = 1'796'841'000;  // 2026-12-10 00:00 IST, seconds since epoch

// One tick per second from 09:15 for `n` ticks: plenty of orders per minute.
std::vector<Tick> ticks(std::size_t n) {
    std::vector<Tick> out;
    out.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        const Price last = 100'000 + 5 * static_cast<Price>(i % 11);
        const auto s = static_cast<std::int64_t>(9 * 3600 + 15 * 60 + i);
        out.push_back(Tick{i + 1, (kMidnight + s) * kNsPerSec, last - 5, last + 5, last, 100});
    }
    return out;
}

void test_steady_state_allocates_nothing() {
    const std::vector<Tick> day = ticks(6'000);  // 09:15 to ~10:55

    // TWAP over 09:15-11:00 in 1-minute buckets, 10-share children: an order
    // on most ticks, so the send/report/OMS path is exercised constantly.
    ScheduleStrategy st(Side::Buy, build_schedule(50'000, 9 * 3600 + 15 * 60, 60, std::vector<Qty>(105, 1)),
                        11 * 3600, 10);
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 50'000;

    LatencyRecorder rec;
    Pipeline p(st, limits);
    p.reserve(8'192);
    p.set_latency_recorder(&rec);

    const std::size_t warm = 500;
    for (std::size_t i = 0; i < warm; ++i) p.on_tick(day[i], mono_ns());

    const std::size_t orders_before = p.oms().stats().orders;
    const std::size_t allocations_before = g_allocations;
    for (std::size_t i = warm; i < day.size(); ++i) p.on_tick(day[i], mono_ns());
    const std::size_t allocations = g_allocations - allocations_before;
    const std::size_t orders = p.oms().stats().orders - orders_before;

    CHECK(orders > 4'000);  // the measured stretch really did trade
    CHECK(p.oms().stats().anomalies == 0);
    if (allocations != 0) std::fprintf(stderr, "hot path allocated %zu times over %zu orders\n", allocations, orders);
    CHECK(allocations == 0);
}

// The same with the shared limit order book: two pipelines (two sessions) on one engine,
// synthetic depth rebuilt on every tick, partial fills and IOC cancels. The book's map
// nodes and id index live in a pool over a preallocated arena, so none of it reaches
// operator new once warm.
void test_book_steady_state_allocates_nothing() {
    const std::vector<Tick> day = ticks(6'000);
    BookConfig c;
    c.depth_levels = 3;
    c.depth_min_qty = 4;  // 12 shares visible per side: 10-share children often sweep two levels
    MatchingEngine engine(c);

    const auto schedule = [] {
        return ScheduleStrategy(Side::Buy, build_schedule(50'000, 9 * 3600 + 15 * 60, 60, std::vector<Qty>(105, 1)),
                                11 * 3600, 10);
    };
    ScheduleStrategy s1 = schedule(), s2 = schedule();
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 50'000;
    Pipeline p1(s1, limits, std::make_unique<BookGateway>(engine));
    Pipeline p2(s2, limits, std::make_unique<BookGateway>(engine));
    p1.reserve(8'192);
    p2.reserve(8'192);

    const std::size_t warm = 500;
    for (std::size_t i = 0; i < warm; ++i) {
        p1.on_tick(day[i]);
        p2.on_tick(day[i]);
    }
    const std::size_t orders_before = p1.oms().stats().orders + p2.oms().stats().orders;
    const std::size_t allocations_before = g_allocations;
    for (std::size_t i = warm; i < day.size(); ++i) {
        p1.on_tick(day[i]);
        p2.on_tick(day[i]);
    }
    const std::size_t allocations = g_allocations - allocations_before;
    const std::size_t orders = p1.oms().stats().orders + p2.oms().stats().orders - orders_before;

    CHECK(orders > 4'000);
    CHECK(p1.oms().stats().cancels + p2.oms().stats().cancels > 0);  // partial fills really happened
    CHECK(p1.oms().stats().anomalies == 0 && p2.oms().stats().anomalies == 0);
    if (allocations != 0) std::fprintf(stderr, "book hot path allocated %zu times over %zu orders\n", allocations, orders);
    CHECK(allocations == 0);
}

// prefault() really maps the pages: filling a prefaulted vector up to its capacity takes
// (almost) no page faults. Counted with getrusage's minor-fault counter. A reserve()-only
// vector is the control: on a kernel without transparent huge pages it faults once per
// 4 KiB page (printed, not asserted, since huge pages change the count).
long minor_faults() {
    rusage u{};
    getrusage(RUSAGE_SELF, &u);
    return u.ru_minflt;
}

void test_prefault_maps_the_pages() {
    constexpr std::size_t n = 1u << 20;  // 8 MiB of int64
    std::vector<std::int64_t> control;
    control.reserve(n);
    long before = minor_faults();
    for (std::size_t i = 0; i < n; ++i) control.push_back(static_cast<std::int64_t>(i));
    const long control_faults = minor_faults() - before;

    std::vector<std::int64_t> v;
    prefault(v, n);
    before = minor_faults();
    for (std::size_t i = 0; i < n; ++i) v.push_back(static_cast<std::int64_t>(i));
    const long faults = minor_faults() - before;
    std::fprintf(stderr, "page faults filling 8 MiB: reserve only %ld, prefaulted %ld\n", control_faults, faults);
    CHECK(v.capacity() >= n && v.size() == n && v[n - 1] == static_cast<std::int64_t>(n - 1));
    CHECK(faults < 16);
}

// The counter itself works: a vector that grows must allocate.
void test_counter_counts() {
    const std::size_t before = g_allocations;
    std::vector<int> v;
    v.push_back(1);
    CHECK(g_allocations > before);
}

}  // namespace

int main() {
    test_counter_counts();
    test_steady_state_allocates_nothing();
    test_book_steady_state_allocates_nothing();
    test_prefault_maps_the_pages();
    return check_summary("hot_path");
}
