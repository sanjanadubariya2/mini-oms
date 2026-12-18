#pragma once

// Offline market analysis: splitting history into days, historical volume
// profiles for VWAP, and the benchmarks an execution is judged against.

#include "types.h"

#include <cstdint>
#include <vector>

namespace oms {

// Splits a tick stream into IST trading days, preserving order.
std::vector<std::vector<Tick>> split_by_day(const std::vector<Tick>& ticks);

// Volume traded in each `interval_sec` bucket of [start_sec, end_sec), one
// entry per bucket (see bucket_count). Ticks outside the window are ignored.
std::vector<Qty> bucket_volumes(const std::vector<Tick>& day, std::int32_t start_sec, std::int32_t end_sec,
                                std::int32_t interval_sec);

// What the market did inside the execution window of one day.
struct WindowBenchmark {
    bool        has_data    = false;  // at least one tick in the window
    Qty         volume      = 0;
    Price       vwap        = 0;      // sum(last * volume) / sum(volume) over the window
    Price       arrival_mid = 0;      // mid of the first tick in the window
    TimestampNs arrival_ts  = 0;
};

WindowBenchmark window_benchmark(const std::vector<Tick>& day, std::int32_t start_sec, std::int32_t end_sec);

// Execution cost of an average fill price against a benchmark, in basis
// points. Positive = worse than the benchmark (bought higher / sold lower).
double cost_bps(Side side, Price avg_px, Price benchmark);

}  // namespace oms
