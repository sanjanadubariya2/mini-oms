#pragma once

// Latency measurement for the hot path.
//
// record() only stores a number into memory allocated up front: no
// allocation, no locking, no I/O. Sorting and printing happen after the run.
//
// Stages of one tick through mini_oms (all from mono_ns()):
//
//   md receive -> pipeline  receiver woke up to read the packet -> pipeline starts on it
//   feed handler            sequence checks + MarketState update
//   strategy                position view + strategy decision
//   risk check              pre-trade checks
//   order send              OMS registration + encoding + send() system call
//   tick-to-trade           packet read (or pipeline entry, for file input) -> order sent
//   order round trip        order handed to Execution -> its ACK/REJECT processed by the OMS

#include "clock.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

namespace oms {

enum class Stage : std::uint8_t {
    MdToPipeline,
    FeedHandler,
    Strategy,
    Risk,
    Send,
    TickToTrade,
    OrderRoundTrip,
    Count_  // number of stages, keep last
};

const char* stage_name(Stage s);

struct LatencySummary {
    std::size_t  count = 0;
    std::int64_t p50   = 0;
    std::int64_t p90   = 0;
    std::int64_t p99   = 0;
    std::int64_t p999  = 0;
    std::int64_t max   = 0;
    double       mean  = 0;
};

class LatencyRecorder {
public:
    explicit LatencyRecorder(std::size_t capacity_per_stage = 200'000);

    // Hot path. Samples beyond capacity are counted as dropped, never stored.
    void record(Stage s, std::int64_t ns) {
        const auto i = static_cast<std::size_t>(s);
        if (count_[i] < capacity_) {
            samples_[i][count_[i]++] = ns;
        } else {
            ++dropped_;
        }
    }

    std::size_t count(Stage s) const { return count_[static_cast<std::size_t>(s)]; }
    std::uint64_t dropped() const { return dropped_; }

    // Percentiles by nearest rank over a sorted copy. Not for the hot path.
    LatencySummary summary(Stage s) const;

    void print(std::FILE* out) const;              // one row per stage that has samples
    void write_csv(const std::string& path) const;  // same, as CSV

    // Median cost of one mono_ns() call: every stage includes about one.
    static std::int64_t clock_overhead_ns();

private:
    static constexpr std::size_t kStages = static_cast<std::size_t>(Stage::Count_);

    std::size_t                                      capacity_;
    std::array<std::vector<std::int64_t>, kStages>   samples_;
    std::array<std::size_t, kStages>                 count_{};
    std::uint64_t                                    dropped_ = 0;
};

}  // namespace oms
