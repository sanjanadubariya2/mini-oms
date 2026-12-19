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

    // Phase 3: the feed below cannot vouch for the data (a gap it could not recover). Ticks
    // are still applied, but MarketState.valid stays false and on_tick() returns false, so
    // the strategy does not run, until the feed is trusted again.
    void set_data_stale(bool stale);
    bool data_stale() const { return data_stale_; }
    std::uint64_t stale_ticks() const { return stale_ticks_; }  // applied while stale

private:
    MarketState   state_;
    bool          seen_any_ = false;
    std::uint64_t gaps_     = 0;
    std::uint64_t stale_    = 0;
    std::uint64_t bad_      = 0;
    std::uint64_t applied_  = 0;
    bool          data_stale_ = false;
    std::uint64_t stale_ticks_ = 0;
};

}  // namespace oms
