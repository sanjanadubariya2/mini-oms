#include "feed_arbiter.h"

#include <stdexcept>

namespace oms {

FeedArbiter::FeedArbiter(std::int64_t gap_timeout_ns, std::size_t max_pending, SeqNum first_seq)
    : gap_timeout_ns_(gap_timeout_ns), max_pending_(max_pending), next_(first_seq) {
    if (max_pending_ == 0) throw std::invalid_argument("max_pending must be > 0");
}

void FeedArbiter::on_packet(const Tick& t, std::int64_t now_ns, std::vector<Tick>& out) {
    const SeqNum seq = t.seq;

    if (seq < next_ || pending_.count(seq) > 0) {
        ++duplicates_;
        return;
    }

    if (seq == next_) {
        out.push_back(t);
        ++delivered_;
        ++next_;
        deliver_ready(out);
        if (!pending_.empty()) hole_since_ns_ = now_ns;  // a later hole: its wait starts now
        return;
    }

    // Early: there is a hole before it.
    if (pending_.empty()) hole_since_ns_ = now_ns;
    pending_.emplace(seq, t);
    ++held_;

    if (pending_.size() > max_pending_) {
        skip_hole(out);
        if (!pending_.empty()) hole_since_ns_ = now_ns;
    }
}

void FeedArbiter::on_timer(std::int64_t now_ns, std::vector<Tick>& out) {
    if (pending_.empty() || now_ns - hole_since_ns_ < gap_timeout_ns_) return;
    skip_hole(out);
    if (!pending_.empty()) hole_since_ns_ = now_ns;
}

void FeedArbiter::finish(SeqNum last_seq, std::vector<Tick>& out) {
    while (!pending_.empty()) skip_hole(out);
    if (last_seq >= next_) {
        lost_ += last_seq - next_ + 1;
        next_ = last_seq + 1;
    }
}

void FeedArbiter::deliver_ready(std::vector<Tick>& out) {
    while (!pending_.empty() && pending_.begin()->first == next_) {
        out.push_back(pending_.begin()->second);
        pending_.erase(pending_.begin());
        ++delivered_;
        ++next_;
    }
}

// Give up on the hole in front of the first held tick and move past it.
void FeedArbiter::skip_hole(std::vector<Tick>& out) {
    const SeqNum first_held = pending_.begin()->first;
    lost_ += first_held - next_;
    next_ = first_held;
    deliver_ready(out);
}

}  // namespace oms
