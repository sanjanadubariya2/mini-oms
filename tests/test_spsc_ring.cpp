// Phase 5: the SPSC ring, the seqlock and the doorbell, single-threaded and under real threads.
// Run the threaded tests under ThreadSanitizer too (-DOMS_TSAN=ON, tools/tsan_tests.sh).
#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

#include "check.h"
#include "seqlock.h"
#include "spsc_ring.h"
#include "threading.h"

using namespace oms;

namespace {

struct Msg {
    std::uint64_t seq = 0;
    std::uint64_t payload[6] = {};  // a 56-byte message: a torn copy would show as mismatched words
    std::uint64_t check = 0;
};

Msg make_msg(std::uint64_t i) {
    Msg m;
    m.seq = i;
    for (int k = 0; k < 6; ++k) m.payload[k] = i * 1'000'003u + static_cast<std::uint64_t>(k);
    m.check = i ^ 0xA5A5'A5A5'A5A5'A5A5ull;
    return m;
}

bool intact(const Msg& m, std::uint64_t expect) {
    if (m.seq != expect || m.check != (expect ^ 0xA5A5'A5A5'A5A5'A5A5ull)) return false;
    for (int k = 0; k < 6; ++k) {
        if (m.payload[k] != expect * 1'000'003u + static_cast<std::uint64_t>(k)) return false;
    }
    return true;
}

void test_empty_full_and_capacity() {
    SpscRing<int> r(5);  // rounded up to 8
    CHECK(r.capacity() == 8);
    int v = -1;
    CHECK(!r.try_pop(v));
    CHECK(r.empty_for_consumer());
    for (int i = 0; i < 8; ++i) CHECK(r.try_push(i));
    CHECK(!r.try_push(99));  // full: refused, nothing overwritten
    CHECK(r.full_events() == 1);
    CHECK(r.size_approx() == 8);
    CHECK(r.high_water() == 8);
    for (int i = 0; i < 8; ++i) {
        CHECK(r.try_pop(v));
        CHECK(v == i);  // FIFO
    }
    CHECK(!r.try_pop(v));
    CHECK(r.pushes() == 8 && r.pops() == 8);
    CHECK_THROWS(SpscRing<int>(0));
    SpscRing<int> tiny(1);
    CHECK(tiny.capacity() == 2);
}

void test_peek_and_pop() {
    SpscRing<int> r(4);
    CHECK(r.peek() == nullptr);
    r.try_push(7);
    r.try_push(8);
    const int* p = r.peek();
    CHECK(p && *p == 7);
    CHECK(r.peek() == p);  // peeking does not consume
    r.pop();
    p = r.peek();
    CHECK(p && *p == 8);
    r.pop();
    CHECK(r.peek() == nullptr);
}

void test_wraparound_of_slots_and_counters() {
    // Indices start 5 short of 2^64: the counters wrap after a few pushes, the slots wrap every
    // 4. Unsigned arithmetic keeps tail - head right across the wrap.
    const std::uint64_t start = ~std::uint64_t{0} - 4;
    SpscRing<std::uint64_t> r(4, start);
    std::uint64_t next_in = 0, next_out = 0, v = 0;
    for (int round = 0; round < 1'000; ++round) {
        const int burst = 1 + round % 4;  // 1..4 pushes, then drain: crosses every slot boundary
        for (int i = 0; i < burst; ++i) CHECK(r.try_push(next_in++));
        if (round % 4 == 3) CHECK(!r.try_push(12345));  // exactly full at 4
        while (r.try_pop(v)) CHECK(v == next_out++);
    }
    CHECK(next_out == next_in);
    CHECK(r.size_approx() == 0);
    CHECK(r.high_water() == 4);
}

// One producer, one consumer, 2 M messages through a small ring: order and contents intact.
void stress(std::size_t capacity, std::uint64_t n, WaitPolicy policy) {
    SpscRing<Msg> r(capacity);
    std::atomic<bool> ok{true};
    std::thread consumer([&] {
        Msg m;
        std::uint32_t idle = 0;
        for (std::uint64_t expect = 0; expect < n;) {
            if (r.try_pop(m)) {
                if (!intact(m, expect)) ok.store(false);
                ++expect;
                idle = 0;
            } else {
                backoff(policy, idle);
            }
        }
    });
    std::uint32_t attempt = 0;
    for (std::uint64_t i = 0; i < n; ++i) {
        const Msg m = make_msg(i);
        while (!r.try_push(m)) backoff(policy, attempt);
        attempt = 0;
    }
    consumer.join();
    CHECK(ok.load());
    CHECK(r.pushes() == n && r.pops() == n);
    CHECK(r.high_water() <= r.capacity());
}

void test_concurrent_order_and_integrity() {
    stress(1'024, 2'000'000, WaitPolicy::Spin);
    stress(8, 500'000, WaitPolicy::Yield);
}

// Capacity 2 and a slow consumer: the producer keeps finding the ring full, and still nothing
// is lost, duplicated or reordered.
void test_saturation_loses_nothing() {
    SpscRing<std::uint64_t> r(2);
    const std::uint64_t n = 20'000;
    std::vector<std::uint64_t> got;
    got.reserve(n);
    std::thread consumer([&] {
        std::uint64_t v;
        while (got.size() < n) {
            if (r.try_pop(v)) {
                got.push_back(v);
                if (got.size() % 64 == 0) std::this_thread::sleep_for(std::chrono::microseconds(20));
            }
        }
    });
    std::uint32_t attempt = 0;
    for (std::uint64_t i = 0; i < n; ++i) {
        while (!r.try_push(i)) backoff(WaitPolicy::Yield, attempt);
    }
    consumer.join();
    bool in_order = got.size() == n;
    for (std::uint64_t i = 0; in_order && i < n; ++i) in_order = got[i] == i;
    CHECK(in_order);
    CHECK(r.full_events() > 0);  // the producer really was held back
    CHECK(r.high_water() == 2);
}

// The writer stores {k, k, ..., k}; readers must never see a mix of two writes.
void test_seqlock_never_tears() {
    struct View {
        std::uint64_t w[9];
    };
    SeqLock<View> cell;
    const std::uint64_t writes = 1'000'000;
    std::atomic<bool> done{false}, ok{true};
    std::thread reader([&] {
        std::uint64_t last = 0, reads = 0;
        while (!done.load(std::memory_order_acquire) || reads < 1'000) {
            const View v = cell.load();
            ++reads;
            for (int i = 1; i < 9; ++i) {
                if (v.w[i] != v.w[0]) ok.store(false);
            }
            if (v.w[0] < last) ok.store(false);  // never older than what was already seen
            last = v.w[0];
        }
    });
    for (std::uint64_t k = 1; k <= writes; ++k) {
        View v;
        for (auto& x : v.w) x = k;
        cell.store(v);
    }
    done.store(true, std::memory_order_release);
    reader.join();
    CHECK(ok.load());
    CHECK(cell.load().w[0] == writes);
}

// Block policy: a consumer that sleeps in poll() with a 10 s timeout. If a wake-up were ever
// lost, the run would stall for 10 s; 20,000 messages with irregular gaps finish in well
// under that.
void test_doorbell_loses_no_wakeup() {
    SpscRing<std::uint64_t> r(64);
    Doorbell bell;
    const std::uint64_t n = 20'000;
    std::atomic<std::uint64_t> received{0};
    std::thread consumer([&] {
        std::vector<pollfd> fds;
        fds.reserve(2);
        std::uint64_t v, expect = 0;
        while (expect < n) {
            if (r.try_pop(v)) {
                if (v == expect) ++expect;
                received.store(expect, std::memory_order_relaxed);
                continue;
            }
            idle_wait(WaitPolicy::Block, bell, fds, 10'000, [&] { return !r.empty_for_consumer(); });
        }
    });
    const auto t0 = std::chrono::steady_clock::now();
    std::uint32_t attempt = 0;
    for (std::uint64_t i = 0; i < n; ++i) {
        while (!r.try_push(i)) backoff(WaitPolicy::Yield, attempt);
        bell.ring();
        if (i % 7 == 0) std::this_thread::yield();  // let the consumer fall asleep now and then
        if (i % 997 == 0) std::this_thread::sleep_for(std::chrono::microseconds(50));
    }
    consumer.join();
    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    CHECK(received.load() == n);
    CHECK(secs < 5.0);
    CHECK(bell.sleeps() > 0);  // it really slept, so the wake-up path was exercised
    CHECK(bell.rings() > 0);
}

// Shutdown: a consumer asleep with no producer activity leaves as soon as it is told to.
void test_stop_wakes_a_sleeping_consumer() {
    SpscRing<int> r(4);
    Doorbell bell;
    std::atomic<bool> stop{false};
    std::thread consumer([&] {
        std::vector<pollfd> fds;
        fds.reserve(2);
        int v;
        while (!stop.load(std::memory_order_acquire)) {
            if (r.try_pop(v)) continue;
            idle_wait(WaitPolicy::Block, bell, fds, 60'000,
                      [&] { return stop.load(std::memory_order_acquire) || !r.empty_for_consumer(); });
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));  // let it fall asleep
    const auto t0 = std::chrono::steady_clock::now();
    stop.store(true, std::memory_order_release);
    bell.ring_always();
    consumer.join();
    const double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    CHECK(ms < 1'000.0);  // not the 60 s timeout
}

// Cross-thread ping-pong over two rings with every policy: each message answered in order.
void test_ping_pong_every_policy() {
    for (const WaitPolicy p : {WaitPolicy::Spin, WaitPolicy::Yield, WaitPolicy::Block}) {
        SpscRing<std::uint64_t> to(16), back(16);
        Doorbell bell_a, bell_b;
        const std::uint64_t n = 20'000;
        std::atomic<bool> ok{true};
        std::thread echo([&] {
            std::vector<pollfd> fds;
            fds.reserve(2);
            std::uint64_t v, expect = 0;
            while (expect < n) {
                if (to.try_pop(v)) {
                    if (v != expect++) ok.store(false);
                    std::uint32_t a = 0;
                    while (!back.try_push(v)) backoff(p, a);
                    bell_a.ring();
                    continue;
                }
                idle_wait(p, bell_b, fds, 1'000, [&] { return !to.empty_for_consumer(); });
            }
        });
        std::vector<pollfd> fds;
        fds.reserve(2);
        for (std::uint64_t i = 0; i < n; ++i) {
            std::uint32_t a = 0;
            while (!to.try_push(i)) backoff(p, a);
            bell_b.ring();
            std::uint64_t v;
            while (!back.try_pop(v)) idle_wait(p, bell_a, fds, 1'000, [&] { return !back.empty_for_consumer(); });
            if (v != i) ok.store(false);
        }
        echo.join();
        CHECK(ok.load());
    }
}

void test_cpu_list_parsing() {
    const std::vector<int> v = parse_cpu_list("0,1,,3,-1");
    CHECK(v.size() == 5 && v[0] == 0 && v[1] == 1 && v[2] == -1 && v[3] == 3 && v[4] == -1);
    CHECK_THROWS(parse_cpu_list("a"));
    CHECK_THROWS(parse_cpu_list("-2"));
    WaitPolicy w;
    CHECK(parse_wait_policy("block", w) && w == WaitPolicy::Block);
    CHECK(!parse_wait_policy("sleep", w));
}

}  // namespace

int main() {
    test_empty_full_and_capacity();
    test_peek_and_pop();
    test_wraparound_of_slots_and_counters();
    test_concurrent_order_and_integrity();
    test_saturation_loses_nothing();
    test_seqlock_never_tears();
    test_doorbell_loses_no_wakeup();
    test_stop_wakes_a_sleeping_consumer();
    test_ping_pong_every_policy();
    test_cpu_list_parsing();
    return check_summary("spsc_ring");
}
