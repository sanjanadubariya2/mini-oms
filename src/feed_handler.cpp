#include "feed_handler.h"

namespace oms {

bool FeedHandler::on_tick(const Tick& t) {
    const SeqNum seq = t.seq;

    // 1. Sequencing: drop anything not newer than what we have, count holes.
    if (seen_any_) {
        if (seq <= state_.last_seq) {
            ++stale_;
            return false;
        }
        gaps_ += seq - state_.last_seq - 1;
    }
    seen_any_ = true;
    state_.last_seq = seq;  // consumed even if the prices turn out to be bad

    // 2. Validation: never let a bad price reach the strategy.
    const Price bid = t.bid, ask = t.ask, last = t.last;
    if (bid <= 0 || ask < bid || last <= 0) {
        ++bad_;
        return false;
    }

    // 3. Normalize into MarketState.
    const Qty volume = t.volume;
    state_.valid = true;
    state_.ts_ns = t.ts_ns;
    state_.bid = bid;
    state_.ask = ask;
    state_.last = last;
    state_.cum_volume += volume;
    state_.cum_notional += last * volume;
    ++applied_;
    return true;
}

}  // namespace oms
