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
//
// Phase 3:
//  - HolePolicy::Hold: holes are never given up on by time. A recovery layer (FeedRecovery)
//    asks for the missing ticks instead, and fills them in with on_recovered(), or gives up
//    with skip_to() after a snapshot. Memory stays bounded: past `max_pending` held ticks the
//    oldest hole is skipped anyway (counted in overflows()).
//  - The gap timeout is a hard bound per tick: measured from when the first tick now held
//    arrived, not restarted each time part of a hole fills (B8).
//  - A tick more than `max_ahead` beyond the next expected seq is dropped as implausible
//    (a corrupt or foreign packet), instead of opening a hole of billions (B8).

#include "types.h"

#include <cstdint>
#include <map>
#include <vector>

namespace oms {

enum class HolePolicy : std::uint8_t { Skip, Hold };

struct SeqRange {
    SeqNum from  = 0;
    SeqNum count = 0;
};

class FeedArbiter {
public:
    explicit FeedArbiter(std::int64_t gap_timeout_ns = 10'000'000, std::size_t max_pending = 1024,
                         SeqNum first_seq = 1, HolePolicy policy = HolePolicy::Skip,
                         SeqNum max_ahead = 1'000'000);

    void set_policy(HolePolicy p) { policy_ = p; }
    HolePolicy policy() const { return policy_; }

    // A packet arrived at local time now_ns. Deliverable ticks are appended to `out`.
    void on_packet(const Tick& t, std::int64_t now_ns, std::vector<Tick>& out);

    // Call regularly: gives up on a hole that has waited too long (Skip policy only).
    void on_timer(std::int64_t now_ns, std::vector<Tick>& out);

    // A tick from a retransmission. Same as a packet, counted as recovered when it was missing.
    void on_recovered(const Tick& t, std::vector<Tick>& out);
    // Gives up on everything before `seq`: held ticks before it are delivered (in order) and
    // the holes between them counted as lost. Used after a snapshot taken at `seq`.
    void skip_to(SeqNum seq, std::vector<Tick>& out);
    // The first missing range: before the first held tick or, with none held, up to
    // `known_last` (e.g. the last seq of the session). count 0 = nothing missing.
    SeqRange hole(SeqNum known_last = 0) const;
    // How long the first held tick has waited (0 if none held).
    std::int64_t oldest_wait_ns(std::int64_t now_ns) const;
    std::size_t pending() const { return pending_.size(); }

    // End of session: release everything held and count every sequence number
    // up to last_seq that never arrived as lost (last_seq 0 = not known).
    void finish(SeqNum last_seq, std::vector<Tick>& out);

    SeqNum next_expected() const { return next_; }
    bool waiting() const { return !pending_.empty(); }

    std::uint64_t delivered() const { return delivered_; }
    std::uint64_t duplicates() const { return duplicates_; }
    std::uint64_t held() const { return held_; }  // arrived early and had to wait
    std::uint64_t lost() const { return lost_; }  // sequence numbers never delivered
    std::uint64_t recovered() const { return recovered_; }        // holes filled by retransmission
    std::uint64_t overflows() const { return overflows_; }        // holes skipped because the buffer was full
    std::uint64_t out_of_window() const { return out_of_window_; }  // implausible seqs dropped

private:
    void deliver_ready(std::vector<Tick>& out);
    void skip_hole(std::vector<Tick>& out);

    bool accept(const Tick& t, std::int64_t now_ns, std::vector<Tick>& out);  // false = duplicate / dropped

    struct Held {
        Tick         tick;
        std::int64_t arrived_ns;
    };

    std::int64_t gap_timeout_ns_;
    std::size_t  max_pending_;
    SeqNum       next_;
    HolePolicy   policy_;
    SeqNum       max_ahead_;
    std::map<SeqNum, Held> pending_;   // early ticks, waiting for the hole before them
    std::uint64_t recovered_ = 0;
    std::uint64_t overflows_ = 0;
    std::uint64_t out_of_window_ = 0;

    std::uint64_t delivered_  = 0;
    std::uint64_t duplicates_ = 0;
    std::uint64_t held_       = 0;
    std::uint64_t lost_       = 0;
};

}  // namespace oms
