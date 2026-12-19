#pragma once
// Threads, waiting and wake-ups for the multithreaded mode (upgrade Phase 5). Linux only
// (eventfd, poll, pthread affinity), like the rest of the networking code.
//
// Wait policies, for a thread that has nothing to do:
//   Spin   re-check at once (with a CPU pause hint). Lowest latency; burns a whole core even
//          when idle, and on an oversubscribed machine steals the core another stage needs.
//   Yield  sched_yield() between checks. Gives the core away if another thread wants it,
//          otherwise behaves like Spin (still ~100% CPU when idle).
//   Block  sleep in poll() until a producer rings this thread's Doorbell (or one of its
//          sockets is ready, or a timer is due). Near-zero idle CPU; each wake-up costs a
//          system call on both sides and the scheduler's wake-up latency (microseconds).
#include <atomic>
#include <cstdint>
#include <exception>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include <poll.h>

namespace oms {

enum class WaitPolicy : std::uint8_t { Spin, Yield, Block };

// Thrown inside a stage that is told to stop because another stage failed (the abort flag):
// unwinds it cleanly. Not an error in itself; the session reports the first real one.
struct StageAborted : std::exception {
    const char* what() const noexcept override { return "stage stopped: another stage failed"; }
};
const char* to_string(WaitPolicy p);
bool parse_wait_policy(const std::string& s, WaitPolicy& out);

// A hint to the CPU that this is a spin-wait loop (x86 PAUSE): saves power and frees
// execution resources for the other hyper-thread.
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

// Wakes a consumer that sleeps under the Block policy. One per consumer thread; any number of
// producers may ring it.
//
// The lost-wake-up problem: the consumer checks its queues (empty), the producer pushes and
// sees "not sleeping" so does not ring, then the consumer goes to sleep: the message waits
// until the next timeout. Fixed by the classic store-then-load pattern on both sides, each
// with a sequentially consistent fence between the store and the load:
//   consumer: sleeping = true ; fence ; re-check queues ; poll()
//   producer: push (tail store) ; fence ; if sleeping: write(eventfd)
// With both fences, at least one side sees the other's store: either the consumer's re-check
// finds the message or the producer sees `sleeping` and rings.
class Doorbell {
public:
    Doorbell();
    ~Doorbell();
    Doorbell(const Doorbell&) = delete;
    Doorbell& operator=(const Doorbell&) = delete;

    int fd() const { return fd_; }

    // Consumer: call before the final re-check of its inputs, then sleep in poll() on fd()
    // (if the re-check found nothing), then call woke().
    void prepare_sleep() noexcept {
        sleeping_.store(true, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_seq_cst);
    }
    // Clears the flag; drain: also empty the eventfd (only if poll() said it was rung).
    void woke(bool drain) noexcept;

    // Producer: after pushing. Cheap when the consumer is awake: one fence and one load.
    void ring() noexcept {
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (sleeping_.load(std::memory_order_relaxed)) ring_slow();
    }
    void ring_always() noexcept { ring_slow(); }  // shutdown: wake it whatever it is doing

    std::uint64_t rings() const { return rings_.load(std::memory_order_relaxed); }
    std::uint64_t sleeps() const { return sleeps_.load(std::memory_order_relaxed); }
    void count_sleep() noexcept { sleeps_.store(sleeps_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed); }

private:
    void ring_slow() noexcept;
    int fd_ = -1;
    alignas(64) std::atomic<bool> sleeping_{false};
    std::atomic<std::uint64_t> rings_{0};   // eventfd writes (producers)
    std::atomic<std::uint64_t> sleeps_{0};  // times the consumer actually slept
};

// Waits once, per policy, after a loop pass that found nothing to do. Block: sleeps in poll()
// on the doorbell plus `fds` for at most timeout_ms (has_work() is the final re-check made
// after prepare_sleep(); if it returns true nothing sleeps). Returns after one pause / yield
// / sleep; the caller loops.
// The Block part: sleeps in poll() on `fds` plus the doorbell. fds needs one spare slot of
// capacity (reserve it) so this never allocates.
void block_on(Doorbell& bell, std::vector<pollfd>& fds, int timeout_ms);
template <typename HasWork>
void idle_wait(WaitPolicy policy, Doorbell& bell, std::vector<pollfd>& fds, int timeout_ms, HasWork&& has_work) {
    if (policy == WaitPolicy::Spin) {
        cpu_relax();
        return;
    }
    if (policy == WaitPolicy::Yield) {
        std::this_thread::yield();
        return;
    }
    bell.prepare_sleep();
    if (has_work()) {  // the re-check after announcing the sleep (see Doorbell)
        bell.woke(false);
        return;
    }
    block_on(bell, fds, timeout_ms);
}

// The waiting a producer does when a queue is full (backpressure). Never sleeps long: the
// consumer is busy, not idle, so it will free a slot soon.
void backoff(WaitPolicy policy, std::uint32_t& attempt) noexcept;

// Pins the calling thread to one CPU. False (and errno set) if the CPU does not exist or the
// call is refused; the thread then runs wherever the scheduler puts it.
bool pin_this_thread(int cpu);
void name_this_thread(const std::string& name);  // shows in top -H / gdb (15 chars max)
std::int64_t thread_cpu_ns();                     // CPU time of the calling thread (user + system)
struct ProcessCpu {
    std::int64_t user_ns = 0;
    std::int64_t sys_ns = 0;
};
ProcessCpu process_cpu();                          // whole process, every thread

// One pipeline stage on its own thread. run() is called once; an exception is caught, stored
// and reported by join() (after which rethrow() raises it on the caller's thread).
class StageThread {
public:
    StageThread() = default;
    StageThread(const StageThread&) = delete;
    StageThread& operator=(const StageThread&) = delete;
    ~StageThread();  // joins if still running

    // cpu < 0: no pinning. on_error runs on the stage thread if run() throws (e.g. to ask the
    // other stages to stop).
    void start(std::string name, int cpu, std::function<void()> run, std::function<void()> on_error);
    void join();
    bool failed() const { return static_cast<bool>(error_); }
    void rethrow() const {
        if (error_) std::rethrow_exception(error_);
    }

    const std::string& name() const { return name_; }
    int cpu() const { return cpu_; }
    bool pinned() const { return pinned_; }
    std::int64_t cpu_ns() const { return cpu_ns_; }          // valid after join()
    std::int64_t wall_ns() const { return end_ns_ - start_ns_; }

private:
    std::thread        thread_;
    std::string        name_;
    int                cpu_ = -1;
    bool               pinned_ = false;
    std::exception_ptr error_;
    std::int64_t       cpu_ns_ = 0;
    std::int64_t       start_ns_ = 0;
    std::int64_t       end_ns_ = 0;
};

// Parses "0,1,2" into CPU ids; "-1" or "" entries mean "not pinned".
std::vector<int> parse_cpu_list(const std::string& s);

}  // namespace oms
