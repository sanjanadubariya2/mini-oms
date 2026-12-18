#pragma once

#include <chrono>
#include <cstdint>

namespace oms {

// Monotonic nanoseconds for measuring durations. On Linux, steady_clock is
// CLOCK_MONOTONIC read through the vDSO: no system call, roughly 20 ns, and
// one timeline shared by every process on the machine.
// (Next step down would be reading the CPU's TSC with rdtsc.)
inline std::int64_t mono_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

}  // namespace oms
