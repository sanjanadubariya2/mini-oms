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
//
// Phase 5, multithreaded mode (--threads mt): each thread records into its own recorder (no
// sharing), merged after the threads are joined. Extra stages:
//   queue X -> Y            message pushed by thread X -> popped by thread Y (time spent queued,
//                           including the wake-up under the Block policy)
//   oms enqueue             risk passed -> order registered and queued for the gateway thread
//   tick-to-enqueue         packet read -> order queued for the gateway thread
//   gateway send            gateway thread: send_order (in-process match, or encode + send())
//   tick-to-trade           packet read -> gateway thread's send_order returned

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
    QueueMdToFeed,
    QueueFeedToStrategy,
    QueueStrategyToOms,
    OmsEnqueue,
    TickToEnqueue,
    QueueOmsToGateway,
    GatewaySend,
    QueueGatewayToOms,
    Count_  // number of stages, keep last
};

const char* stage_name(Stage s);

struct LatencySummary {
    std::size_t  count = 0;
    std::int64_t p50   = 0;
    std::int64_t p90   = 0;
    std::int64_t p95   = 0;
    std::int64_t p99   = 0;
    std::int64_t p999  = 0;
    std::int64_t max   = 0;
    double       mean  = 0;
};

// A set of stages, one bit each (Stage values), for a recorder that needs only some.
using StageMask = std::uint32_t;
inline constexpr StageMask stage_bit(Stage s) { return StageMask{1} << static_cast<unsigned>(s); }
inline constexpr StageMask kAllStages = (StageMask{1} << static_cast<unsigned>(Stage::Count_)) - 1;
// What the single-threaded loop records (the queue / gateway stages are --threads mt only).
inline constexpr StageMask kSingleThreadStages =
    stage_bit(Stage::MdToPipeline) | stage_bit(Stage::FeedHandler) | stage_bit(Stage::Strategy) |
    stage_bit(Stage::Risk) | stage_bit(Stage::Send) | stage_bit(Stage::TickToTrade) | stage_bit(Stage::OrderRoundTrip);
static_assert(static_cast<unsigned>(Stage::Count_) <= 32, "StageMask has 32 bits");

class LatencyRecorder {
public:
    // Allocates (and touches) capacity_per_stage samples for each stage in `stages`, up front,
    // so record() never allocates or page-faults. A stage outside the set has no room: its
    // samples are counted as dropped.
    explicit LatencyRecorder(std::size_t capacity_per_stage = 200'000, StageMask stages = kAllStages);

    // Hot path. Samples beyond capacity are counted as dropped, never stored.
    void record(Stage s, std::int64_t ns) {
        const auto i = static_cast<std::size_t>(s);
        if (count_[i] < cap_[i]) {
            samples_[i][count_[i]++] = ns;
        } else {
            ++dropped_;
        }
    }

    std::size_t count(Stage s) const { return count_[static_cast<std::size_t>(s)]; }
    // Appends other's samples (after its thread has been joined). Over capacity: dropped, counted.
    void merge(const LatencyRecorder& other);
    std::uint64_t dropped() const { return dropped_; }

    // Percentiles by nearest rank over a sorted copy. Not for the hot path.
    LatencySummary summary(Stage s) const;

    void print(std::FILE* out) const;              // one row per stage that has samples
    void write_csv(const std::string& path) const;  // same, as CSV
    // Phase 8: every sample, one row each (stage,ns), for distribution charts. Off the hot path.
    void write_samples_csv(const std::string& path) const;

    // Median cost of one mono_ns() call: every stage includes about one.
    static std::int64_t clock_overhead_ns();

private:
    static constexpr std::size_t kStages = static_cast<std::size_t>(Stage::Count_);

    std::array<std::size_t, kStages>                 cap_{};  // per stage: capacity, or 0 if not recorded
    std::array<std::vector<std::int64_t>, kStages>   samples_;
    std::array<std::size_t, kStages>                 count_{};
    std::uint64_t                                    dropped_ = 0;
};

}  // namespace oms
