// Micro-benchmarks for the Phase 5 inter-thread primitives.
//
//   ./build/bench_spsc [--n N] [--cpus A,B] [--rounds R]
//
//   1. Throughput: one producer thread pushes N 64-byte messages, one consumer pops them.
//      SpscRing with its fields on separate cache lines (Align 64), the same ring with them
//      packed together (Align 8: false sharing), and a mutex + std::deque queue of the same
//      capacity. Best of R rounds, both threads busy-spinning when full / empty.
//   2. Ping-pong: one message goes A -> B -> A through two rings, one at a time; round trip
//      p50 / p99 / max per wait policy (spin, yield, block). This is the cost of one hand-off
//      between threads, the thing the five-thread pipeline pays on every stage.
//   3. SeqLock: store and load cost on one thread, and how often a reader retries while
//      another thread writes as fast as it can.
//
// --cpus pins the two threads (default: not pinned). Numbers depend on the machine and on
// whether the two threads share a physical core; see docs/BASELINE.md for the conditions.

#include "clock.h"
#include "seqlock.h"
#include "spsc_ring.h"
#include "threading.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace oms;

namespace {

struct Msg {  // the size of a cache line, like the pipeline's smaller messages
    std::uint64_t seq = 0;
    std::uint64_t pad[7] = {};
};

// A bounded queue the textbook way: one mutex around a deque.
class MutexQueue {
public:
    explicit MutexQueue(std::size_t cap) : cap_(cap) {}
    bool try_push(const Msg& m) {
        std::lock_guard<std::mutex> g(mu_);
        if (q_.size() >= cap_) return false;
        q_.push_back(m);
        return true;
    }
    bool try_pop(Msg& m) {
        std::lock_guard<std::mutex> g(mu_);
        if (q_.empty()) return false;
        m = q_.front();
        q_.pop_front();
        return true;
    }

private:
    std::mutex      mu_;
    std::deque<Msg> q_;
    std::size_t     cap_;
};

int g_cpu[2] = {-1, -1};

void pin(int which) {
    if (g_cpu[which] >= 0 && !pin_this_thread(g_cpu[which])) std::fprintf(stderr, "could not pin to cpu %d\n", g_cpu[which]);
}

// Returns messages per second (producer start -> consumer saw the last one).
template <typename Q>
double throughput_once(Q& q, std::uint64_t n) {
    std::atomic<bool> go{false};
    std::uint64_t     bad = 0;
    std::int64_t      t_end = 0;
    std::thread consumer([&] {
        pin(1);
        while (!go.load(std::memory_order_acquire)) cpu_relax();
        Msg m;
        for (std::uint64_t i = 0; i < n; ++i) {
            while (!q.try_pop(m)) cpu_relax();
            bad += m.seq != i;
        }
        t_end = mono_ns();
    });
    pin(0);
    const std::int64_t t0 = mono_ns();
    go.store(true, std::memory_order_release);
    Msg m;
    for (std::uint64_t i = 0; i < n; ++i) {
        m.seq = i;
        while (!q.try_push(m)) cpu_relax();
    }
    consumer.join();
    if (bad) {
        std::fprintf(stderr, "ORDER ERROR: %llu messages out of order\n", static_cast<unsigned long long>(bad));
        std::exit(1);
    }
    return static_cast<double>(n) * 1e9 / static_cast<double>(t_end - t0);
}

template <typename MakeQ>
double best_throughput(MakeQ make, std::uint64_t n, int rounds) {
    double best = 0;
    for (int r = 0; r < rounds; ++r) {
        auto q = make();
        best = std::max(best, throughput_once(*q, n));
    }
    return best;
}

struct Pct {
    std::int64_t p50, p99, max;
};

Pct percentiles(std::vector<std::int64_t>& v) {
    std::sort(v.begin(), v.end());
    const auto at = [&](double p) { return v[static_cast<std::size_t>(p * static_cast<double>(v.size() - 1))]; };
    return Pct{at(0.50), at(0.99), v.back()};
}

// Round trip A -> B -> A, one message in flight. Policy as in the pipeline: spin, yield, or
// sleep on an eventfd doorbell (Block) with the same lost-wake-up protocol.
Pct ping_pong(WaitPolicy policy, std::uint64_t n) {
    SpscRing<Msg> ab(64), ba(64);
    Doorbell bell_a, bell_b;
    std::vector<pollfd> fds_a, fds_b;  // one per thread: block_on appends the doorbell to it
    fds_a.reserve(1);
    fds_b.reserve(1);
    std::vector<std::int64_t> rtt;
    rtt.reserve(n);
    std::thread b([&] {
        pin(1);
        Msg m;
        for (std::uint64_t i = 0; i < n + 1'000; ++i) {
            while (!ab.try_pop(m)) idle_wait(policy, bell_b, fds_b, 100, [&] { return !ab.empty_for_consumer(); });
            while (!ba.try_push(m)) cpu_relax();
            if (policy == WaitPolicy::Block) bell_a.ring();
        }
    });
    pin(0);
    Msg m;
    for (std::uint64_t i = 0; i < n + 1'000; ++i) {  // the first 1,000 warm up
        const std::int64_t t0 = mono_ns();
        m.seq = i;
        while (!ab.try_push(m)) cpu_relax();
        if (policy == WaitPolicy::Block) bell_b.ring();
        while (!ba.try_pop(m)) idle_wait(policy, bell_a, fds_a, 100, [&] { return !ba.empty_for_consumer(); });
        if (i >= 1'000) rtt.push_back(mono_ns() - t0);
    }
    b.join();
    return percentiles(rtt);
}

Pct ping_pong_mutex(std::uint64_t n) {  // the same with mutex queues, spinning on try_pop
    MutexQueue ab(64), ba(64);
    std::vector<std::int64_t> rtt;
    rtt.reserve(n);
    std::thread b([&] {
        pin(1);
        Msg m;
        for (std::uint64_t i = 0; i < n + 1'000; ++i) {
            while (!ab.try_pop(m)) cpu_relax();
            while (!ba.try_push(m)) cpu_relax();
        }
    });
    pin(0);
    Msg m;
    for (std::uint64_t i = 0; i < n + 1'000; ++i) {
        const std::int64_t t0 = mono_ns();
        while (!ab.try_push(m)) cpu_relax();
        while (!ba.try_pop(m)) cpu_relax();
        if (i >= 1'000) rtt.push_back(mono_ns() - t0);
    }
    b.join();
    return percentiles(rtt);
}

struct View {  // the size of the OMS -> strategy snapshot
    std::uint64_t gen, intents;
    std::int64_t  a, b, c, d;
};

void seqlock_bench(std::uint64_t n) {
    SeqLock<View> s;
    View v{};
    std::int64_t t0 = mono_ns();
    for (std::uint64_t i = 0; i < n; ++i) {
        v.gen = i;
        s.store(v);
    }
    const double store_ns = static_cast<double>(mono_ns() - t0) / static_cast<double>(n);
    std::uint64_t sink = 0;
    t0 = mono_ns();
    for (std::uint64_t i = 0; i < n; ++i) sink += s.load().gen;
    const double load_ns = static_cast<double>(mono_ns() - t0) / static_cast<double>(n);

    // Contended: a writer storing as fast as it can, a reader loading n times. Every value
    // the writer stores has a == b == c == d == gen, so a torn copy would show.
    s.store(View{});
    std::atomic<bool> stop{false};
    std::thread w([&] {
        pin(1);
        View x{};
        while (!stop.load(std::memory_order_relaxed)) {
            ++x.gen;
            x.a = x.b = x.c = x.d = static_cast<std::int64_t>(x.gen);
            s.store(x);
        }
    });
    pin(0);
    const std::uint64_t v0 = s.version();
    while (s.version() == v0) cpu_relax();  // the writer is running
    const std::uint64_t r0 = s.retries();
    std::uint64_t torn = 0;
    t0 = mono_ns();
    for (std::uint64_t i = 0; i < n; ++i) {
        const View x = s.load();
        torn += !(x.a == static_cast<std::int64_t>(x.gen) && x.b == x.a && x.c == x.a && x.d == x.a);
    }
    const double contended_ns = static_cast<double>(mono_ns() - t0) / static_cast<double>(n);
    stop.store(true);
    w.join();
    std::printf("seqlock (48-byte view)   store %.1f ns   load %.1f ns   contended load %.1f ns   "
                "retries %.3f per load   torn reads %llu%s\n",
                store_ns, load_ns, contended_ns, static_cast<double>(s.retries() - r0) / static_cast<double>(n),
                static_cast<unsigned long long>(torn), sink == 42 ? " " : "");
}

}  // namespace

int main(int argc, char** argv) {
    std::uint64_t n = 20'000'000;
    int rounds = 3;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--n" && i + 1 < argc) {
            n = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--rounds" && i + 1 < argc) {
            rounds = std::atoi(argv[++i]);
        } else if (a == "--cpus" && i + 1 < argc) {
            const std::vector<int> c = parse_cpu_list(argv[++i]);
            for (std::size_t k = 0; k < 2 && k < c.size(); ++k) g_cpu[k] = c[k];
        } else {
            std::fprintf(stderr, "usage: bench_spsc [--n N] [--rounds R] [--cpus A,B]\n");
            return 2;
        }
    }
    std::printf("bench_spsc: %llu messages of %zu bytes, best of %d rounds, threads on cpus %d,%d (-1 = not pinned), "
                "%u hardware threads\n",
                static_cast<unsigned long long>(n), sizeof(Msg), rounds, g_cpu[0], g_cpu[1],
                std::thread::hardware_concurrency());

    std::printf("\nthroughput (capacity 1024, both sides spinning)      Mmsg/s\n");
    const double padded = best_throughput([] { return std::make_unique<SpscRing<Msg, 64>>(1'024); }, n, rounds);
    const double packed = best_throughput([] { return std::make_unique<SpscRing<Msg, 8>>(1'024); }, n, rounds);
    const double mutexq = best_throughput([] { return std::make_unique<MutexQueue>(1'024); }, n / 10, rounds);
    std::printf("  SpscRing, fields on separate cache lines (64)   %8.1f\n", padded / 1e6);
    std::printf("  SpscRing, fields packed together (8)            %8.1f   (%.2fx of padded)\n", packed / 1e6, packed / padded);
    std::printf("  mutex + std::deque                              %8.1f   (%.2fx of padded; n/10 messages)\n",
                mutexq / 1e6, mutexq / padded);

    const std::uint64_t pp = std::min<std::uint64_t>(n / 20, 200'000);
    std::printf("\nping-pong round trip, one message in flight (%llu round trips)   p50 / p99 / max ns\n",
                static_cast<unsigned long long>(pp));
    for (const WaitPolicy w : {WaitPolicy::Spin, WaitPolicy::Yield, WaitPolicy::Block}) {
        const Pct p = ping_pong(w, w == WaitPolicy::Block ? pp / 4 : pp);
        std::printf("  SpscRing, %-5s   %9lld %9lld %11lld\n", to_string(w), static_cast<long long>(p.p50),
                    static_cast<long long>(p.p99), static_cast<long long>(p.max));
    }
    const Pct pm = ping_pong_mutex(pp);
    std::printf("  mutex queue, spin %9lld %9lld %11lld\n", static_cast<long long>(pm.p50), static_cast<long long>(pm.p99),
                static_cast<long long>(pm.max));

    std::printf("\n");
    seqlock_bench(n / 4);
    return 0;
}
