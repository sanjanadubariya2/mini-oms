#pragma once

// Box 1: Feed Handler. Decodes ticks, detects dropped packets, and keeps the
// normalized MarketState that Strategy and Risk read.

#include "types.h"

#include <cstdint>

namespace oms {

class FeedHandler {
public:
    // Returns true if the tick was applied. Returns false for ticks that must
    // be ignored: duplicates / out-of-order (seq not newer than the last one)
    // and bad prices (bid <= 0 or crossed book). A jump in seq counts as gaps.
    bool on_tick(const Tick& t);

    const MarketState& state() const { return state_; }

    std::uint64_t gaps() const { return gaps_; }      // missing sequence numbers
    std::uint64_t stale() const { return stale_; }    // duplicate / out-of-order ticks dropped
    std::uint64_t bad() const { return bad_; }        // ticks with invalid prices dropped
    std::uint64_t applied() const { return applied_; }

private:
    MarketState   state_;
    bool          seen_any_ = false;
    std::uint64_t gaps_     = 0;
    std::uint64_t stale_    = 0;
    std::uint64_t bad_      = 0;
    std::uint64_t applied_  = 0;
};

}  // namespace oms
