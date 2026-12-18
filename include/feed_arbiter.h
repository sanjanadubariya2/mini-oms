#pragma once

// A/B line arbitration. Exchanges publish the same sequenced feed on two
// independent lines so that a packet lost on one can be taken from the other.
// The arbiter merges every copy it receives into one stream, in sequence
// order, without duplicates:
//
//  - the next expected seq is delivered at once, then any held ticks after it;
//  - a tick that arrives early (a hole before it) is held, because the missing
//    one may still come from the other line;
//  - a hole is declared lost when it has been waited on for `gap_timeout_ns`,
//    or when more than `max_pending` ticks are held behind it;
//  - a copy of something already delivered or lost is a duplicate and dropped.
//
// Works the same with a single line: then holes simply cost the timeout.

#include "types.h"

#include <cstdint>
#include <map>
#include <vector>

namespace oms {

class FeedArbiter {
public:
    explicit FeedArbiter(std::int64_t gap_timeout_ns = 10'000'000, std::size_t max_pending = 1024,
                         SeqNum first_seq = 1);

    // A packet arrived at local time now_ns. Deliverable ticks are appended to `out`.
    void on_packet(const Tick& t, std::int64_t now_ns, std::vector<Tick>& out);

    // Call regularly: gives up on a hole that has waited too long.
    void on_timer(std::int64_t now_ns, std::vector<Tick>& out);

    // End of session: release everything held and count every sequence number
    // up to last_seq that never arrived as lost (last_seq 0 = not known).
    void finish(SeqNum last_seq, std::vector<Tick>& out);

    SeqNum next_expected() const { return next_; }
    bool waiting() const { return !pending_.empty(); }

    std::uint64_t delivered() const { return delivered_; }
    std::uint64_t duplicates() const { return duplicates_; }
    std::uint64_t held() const { return held_; }  // arrived early and had to wait
    std::uint64_t lost() const { return lost_; }  // sequence numbers never delivered

private:
    void deliver_ready(std::vector<Tick>& out);
    void skip_hole(std::vector<Tick>& out);

    std::int64_t gap_timeout_ns_;
    std::size_t  max_pending_;
    SeqNum       next_;
    std::map<SeqNum, Tick> pending_;   // early ticks, waiting for the hole before them
    std::int64_t hole_since_ns_ = 0;   // when the current hole started being waited on

    std::uint64_t delivered_  = 0;
    std::uint64_t duplicates_ = 0;
    std::uint64_t held_       = 0;
    std::uint64_t lost_       = 0;
};

}  // namespace oms
