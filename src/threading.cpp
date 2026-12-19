#include "threading.h"

#include <cerrno>
#include <ctime>
#include <sstream>
#include <stdexcept>
#include <system_error>

#include <pthread.h>
#include <sched.h>
#include <sys/eventfd.h>
#include <sys/resource.h>
#include <unistd.h>

#include "clock.h"

namespace oms {

const char* to_string(WaitPolicy p) {
    switch (p) {
        case WaitPolicy::Spin: return "spin";
        case WaitPolicy::Yield: return "yield";
        case WaitPolicy::Block: return "block";
    }
    return "?";
}

bool parse_wait_policy(const std::string& s, WaitPolicy& out) {
    if (s == "spin") out = WaitPolicy::Spin;
    else if (s == "yield") out = WaitPolicy::Yield;
    else if (s == "block") out = WaitPolicy::Block;
    else return false;
    return true;
}

// ---- Doorbell -----------------------------------------------------------------------------

Doorbell::Doorbell() {
    fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "eventfd");
}

Doorbell::~Doorbell() {
    if (fd_ >= 0) ::close(fd_);
}

void Doorbell::ring_slow() noexcept {
    const std::uint64_t one = 1;
    // EAGAIN only if the counter is at its maximum: it is ringing already. Nothing to do.
    [[maybe_unused]] const ssize_t n = ::write(fd_, &one, sizeof one);
    rings_.store(rings_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);  // stat only
}

void Doorbell::woke(bool drain) noexcept {
    sleeping_.store(false, std::memory_order_relaxed);
    if (!drain) return;
    std::uint64_t v;  // eventfd: one read returns and clears the whole count
    [[maybe_unused]] const ssize_t n = ::read(fd_, &v, sizeof v);
}

void block_on(Doorbell& bell, std::vector<pollfd>& fds, int timeout_ms) {
    fds.push_back(pollfd{bell.fd(), POLLIN, 0});
    bell.count_sleep();
    const int n = ::poll(fds.data(), fds.size(), timeout_ms);  // EINTR / timeout: the caller re-checks
    const bool rung = n > 0 && (fds.back().revents & POLLIN);
    fds.pop_back();
    bell.woke(rung);
}

void backoff(WaitPolicy policy, std::uint32_t& attempt) noexcept {
    ++attempt;
    if (policy == WaitPolicy::Spin && attempt < 1'000'000) {
        cpu_relax();
        return;
    }
    if (attempt < 64 || policy == WaitPolicy::Yield) {
        std::this_thread::yield();
        return;
    }
    // Block, and a consumer that has not freed a slot in 64 yields: sleep a little.
    timespec ts{0, 20'000};
    ::nanosleep(&ts, nullptr);
}

// ---- thread helpers -----------------------------------------------------------------------

bool pin_this_thread(int cpu) {
    if (cpu < 0) return false;
    cpu_set_t set;
    CPU_ZERO(&set);
    if (cpu >= CPU_SETSIZE) {
        errno = EINVAL;
        return false;
    }
    CPU_SET(cpu, &set);
    const int rc = ::pthread_setaffinity_np(::pthread_self(), sizeof set, &set);
    if (rc != 0) {
        errno = rc;
        return false;
    }
    return true;
}

void name_this_thread(const std::string& name) {
    ::pthread_setname_np(::pthread_self(), name.substr(0, 15).c_str());
}

std::int64_t thread_cpu_ns() {
    timespec ts{};
    ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<std::int64_t>(ts.tv_sec) * 1'000'000'000 + ts.tv_nsec;
}

ProcessCpu process_cpu() {
    rusage ru{};
    ::getrusage(RUSAGE_SELF, &ru);
    const auto ns = [](const timeval& tv) {
        return static_cast<std::int64_t>(tv.tv_sec) * 1'000'000'000 + static_cast<std::int64_t>(tv.tv_usec) * 1'000;
    };
    return ProcessCpu{ns(ru.ru_utime), ns(ru.ru_stime)};
}

StageThread::~StageThread() {
    if (thread_.joinable()) thread_.join();
}

void StageThread::start(std::string name, int cpu, std::function<void()> run, std::function<void()> on_error) {
    if (thread_.joinable()) throw std::logic_error("stage thread already started");
    name_ = std::move(name);
    cpu_ = cpu;
    thread_ = std::thread([this, run = std::move(run), on_error = std::move(on_error)] {
        name_this_thread(name_);
        pinned_ = pin_this_thread(cpu_);  // read by join()'s caller after join: ordered by the join
        start_ns_ = mono_ns();
        try {
            run();
        } catch (...) {
            error_ = std::current_exception();
            if (on_error) on_error();
        }
        end_ns_ = mono_ns();
        cpu_ns_ = thread_cpu_ns();
    });
}

void StageThread::join() {
    if (thread_.joinable()) thread_.join();
}

std::vector<int> parse_cpu_list(const std::string& s) {
    std::vector<int> out;
    std::stringstream in(s);
    std::string item;
    while (std::getline(in, item, ',')) {
        if (item.empty()) {
            out.push_back(-1);
            continue;
        }
        std::size_t used = 0;
        const int v = std::stoi(item, &used);
        if (used != item.size() || v < -1) throw std::invalid_argument("bad cpu id: " + item);
        out.push_back(v);
    }
    return out;
}

}  // namespace oms
