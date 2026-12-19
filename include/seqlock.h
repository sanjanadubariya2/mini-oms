#pragma once
// Single-writer "latest value" cell: a sequence lock (upgrade Phase 5).
//
// The writer never waits. A reader retries until it gets a copy no write overlapped. Used for
// the OMS -> strategy position view: the strategy needs the newest state, not every state,
// and the writer (the OMS thread) must never block on the strategy thread, or the two could
// deadlock (each waiting for the other's queue).
//
// Writer:  seq odd (relaxed) ; release fence ; data words (relaxed) ; seq even (release)
// Reader:  s1 = seq (acquire), retry if odd ; data words (relaxed) ; acquire fence ;
//          s2 = seq (relaxed) ; retry if s1 != s2
// If any data word read was written by a newer write, the acquire fence synchronises with
// that write's release fence, so the reader's s2 sees at least its odd value: retry. If s1 ==
// s2 and even, every word came from the write that published s1.
//
// The data is held in std::atomic<uint64_t> words, not a plain T: a plain T read while it is
// being written is a data race (undefined behaviour) even if the result is thrown away.
// Relaxed atomic word accesses cost the same as plain moves on x86 and are race-free.
#include <atomic>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "spsc_ring.h"  // kCacheLine

namespace oms {

template <typename T>
class SeqLock {
    static_assert(std::is_trivially_copyable_v<T>, "copied word by word");
    static constexpr std::size_t kWords = (sizeof(T) + 7) / 8;

public:
    SeqLock() { store(T{}); }
    SeqLock(const SeqLock&) = delete;
    SeqLock& operator=(const SeqLock&) = delete;

    // Writer thread only.
    void store(const T& v) noexcept {
        std::uint64_t w[kWords] = {};
        std::memcpy(w, &v, sizeof(T));
        const std::uint64_t s = seq_.load(std::memory_order_relaxed);
        seq_.store(s + 1, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);
        for (std::size_t i = 0; i < kWords; ++i) words_[i].store(w[i], std::memory_order_relaxed);
        seq_.store(s + 2, std::memory_order_release);
    }

    // Any thread. Spins only while a write is in progress (a few nanoseconds).
    T load() const noexcept {
        std::uint64_t w[kWords];
        for (;;) {
            const std::uint64_t s1 = seq_.load(std::memory_order_acquire);
            if (s1 & 1u) continue;
            for (std::size_t i = 0; i < kWords; ++i) w[i] = words_[i].load(std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_acquire);
            if (seq_.load(std::memory_order_relaxed) == s1) break;
            retries_.fetch_add(1, std::memory_order_relaxed);
        }
        T v;
        std::memcpy(&v, w, sizeof(T));
        return v;
    }

    // Changes on every store: a reader can skip load() when it has not changed.
    std::uint64_t version() const noexcept { return seq_.load(std::memory_order_acquire); }
    std::uint64_t retries() const noexcept { return retries_.load(std::memory_order_relaxed); }

private:
    alignas(kCacheLine) std::atomic<std::uint64_t> seq_{0};
    std::atomic<std::uint64_t> words_[kWords];
    mutable std::atomic<std::uint64_t> retries_{0};  // reader-side statistic only
};

}  // namespace oms
