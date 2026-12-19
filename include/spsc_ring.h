#pragma once
// Bounded single-producer single-consumer ring buffer (upgrade Phase 5).
//
// Exactly one thread may call the producer side (try_push) and exactly one the consumer side
// (try_pop / peek / pop) at any time. Which thread that is may change, but only through some
// other synchronisation that orders the old owner's last call before the new owner's first
// (e.g. a thread join, or a message through another queue). Nothing else is safe.
//
// How it works:
//   - Storage is one array of `capacity` slots (a power of two), allocated in the constructor.
//     Push and pop never allocate.
//   - tail_ counts pushes, head_ counts pops. Both only grow (64-bit: they never wrap in
//     practice; unsigned arithmetic stays correct even if they do). Slot = index & mask.
//     Empty: head == tail. Full: tail - head == capacity. No slot is wasted.
//   - Producer: write the slot, then tail_.store(release). Consumer: tail_.load(acquire), then
//     read the slot. The release/acquire pair makes the slot's contents visible before the
//     consumer can see the new tail.
//   - Consumer: read the slot, then head_.store(release). Producer: head_.load(acquire) before
//     reusing a slot. So a slot is never overwritten while it is still being read.
//   - Each side keeps a private copy of the other side's index (head_cache_, tail_cache_) and
//     re-reads the shared one only when the copy says full / empty. In steady state each push
//     and pop touches the other side's cache line rarely, not every time.
//   - The producer's fields and the consumer's fields sit on separate cache lines (Align), so
//     the two threads do not invalidate each other's line on every operation (false sharing).
//     Align = alignof(std::uint64_t) packs them together; bench_spsc measures the difference.
//
// Lock-free and wait-free: every call finishes in a bounded number of its own steps whatever
// the other thread does (no loop waits on the other thread). Full / empty are reported, not
// waited for: the caller decides between spinning, yielding, sleeping or giving up
// (threading.h).
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <type_traits>

namespace oms {

inline constexpr std::size_t kCacheLine = 64;  // x86-64; the adjacent-line prefetcher pairs lines into 128 B

template <typename T, std::size_t Align = kCacheLine>
class SpscRing {
    static_assert(std::is_trivially_copyable_v<T>, "messages are copied by value; no destructors in the ring");
    static_assert(std::is_default_constructible_v<T>, "slots are default-constructed up front");
    static_assert(Align >= alignof(std::uint64_t) && (Align & (Align - 1)) == 0, "Align must be a power of two");

public:
    // capacity: rounded up to a power of two, at least 2. start_index: where both indices begin
    // (tests use a value near 2^64 to exercise the counters wrapping).
    explicit SpscRing(std::size_t capacity, std::uint64_t start_index = 0) {
        if (capacity == 0 || capacity > (std::size_t{1} << 30)) throw std::invalid_argument("bad ring capacity");
        std::size_t c = 2;
        while (c < capacity) c <<= 1;
        capacity_ = c;
        mask_ = c - 1;
        slots_.reset(new T[c]());
        tail_.store(start_index, std::memory_order_relaxed);
        head_.store(start_index, std::memory_order_relaxed);
        head_cache_ = start_index;
        tail_cache_ = start_index;
    }
    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    // ---- producer side --------------------------------------------------------------------
    // False if full (counted in full_events()); nothing is written then.
    bool try_push(const T& v) noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);  // only this thread writes it
        if (tail - head_cache_ >= capacity_) {
            head_cache_ = head_.load(std::memory_order_acquire);
            if (tail - head_cache_ >= capacity_) {
                bump(full_events_);
                return false;
            }
        }
        slots_[tail & mask_] = v;
        tail_.store(tail + 1, std::memory_order_release);  // publishes the slot
        bump(pushes_);
        // High-water mark against the cached head: an upper bound, so the shared head is
        // re-read only when it might be a new maximum (rare after warm-up).
        std::uint64_t occupied = tail + 1 - head_cache_;
        if (occupied > hwm_local_) {
            head_cache_ = head_.load(std::memory_order_acquire);
            occupied = tail + 1 - head_cache_;
            if (occupied > hwm_local_) {
                hwm_local_ = occupied;
                high_water_.store(occupied, std::memory_order_relaxed);
            }
        }
        return true;
    }

    // ---- consumer side --------------------------------------------------------------------
    // False if empty.
    bool try_pop(T& out) noexcept {
        const T* p = peek();
        if (!p) return false;
        out = *p;
        pop();
        return true;
    }
    // The oldest message without removing it (nullptr if empty). Valid until pop().
    const T* peek() noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed);  // only this thread writes it
        if (head == tail_cache_) {
            tail_cache_ = tail_.load(std::memory_order_acquire);
            if (head == tail_cache_) return nullptr;
        }
        return &slots_[head & mask_];
    }
    // Removes the message peek() returned. Only after a successful peek().
    void pop() noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed);
        head_.store(head + 1, std::memory_order_release);  // the slot may now be reused
        bump(pops_);
    }
    // Consumer's view: true if nothing is visible right now.
    bool empty_for_consumer() noexcept { return peek() == nullptr; }

    // ---- either thread, or a monitor (approximate while both run) -------------------------
    std::size_t capacity() const noexcept { return capacity_; }
    std::size_t size_approx() const noexcept {
        const std::uint64_t h = head_.load(std::memory_order_acquire);
        const std::uint64_t t = tail_.load(std::memory_order_acquire);
        return t >= h ? static_cast<std::size_t>(t - h) : 0;  // t >= h unless read mid-update
    }
    std::uint64_t pushes() const noexcept { return pushes_.load(std::memory_order_relaxed); }
    std::uint64_t pops() const noexcept { return pops_.load(std::memory_order_relaxed); }
    std::uint64_t full_events() const noexcept { return full_events_.load(std::memory_order_relaxed); }
    std::uint64_t high_water() const noexcept { return high_water_.load(std::memory_order_relaxed); }

private:
    // A single writer updates each counter: load + store, no read-modify-write instruction.
    static void bump(std::atomic<std::uint64_t>& c) noexcept {
        c.store(c.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }

    // Read-only after construction: shared by both threads, never written, so never invalidated.
    alignas(Align) std::size_t capacity_ = 0;
    std::size_t                mask_ = 0;
    std::unique_ptr<T[]>       slots_;

    // Producer's line.
    alignas(Align) std::atomic<std::uint64_t> tail_{0};
    std::uint64_t              head_cache_ = 0;
    std::uint64_t              hwm_local_ = 0;
    std::atomic<std::uint64_t> pushes_{0};
    std::atomic<std::uint64_t> full_events_{0};
    std::atomic<std::uint64_t> high_water_{0};

    // Consumer's line.
    alignas(Align) std::atomic<std::uint64_t> head_{0};
    std::uint64_t              tail_cache_ = 0;
    std::atomic<std::uint64_t> pops_{0};
};

}  // namespace oms
