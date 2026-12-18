// Proves the hot path doesn't touch the heap: this executable replaces the
// global operator new with one that counts calls, warms a pipeline up, then
// checks that thousands more ticks (with orders, fills and latency recording)
// allocate nothing at all.
//
// Heap allocation is avoided on hot paths because malloc can take a lock,
// touch new pages, or wander into the kernel: rare but large latency spikes.

#include "check.h"
#include "latency.h"
#include "pipeline.h"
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
    limits.max_position = 50'000;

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
    return check_summary("hot_path");
}
