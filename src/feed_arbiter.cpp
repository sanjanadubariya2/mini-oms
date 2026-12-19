#include "feed_arbiter.h"

#include <stdexcept>

namespace oms {

FeedArbiter::FeedArbiter(std::int64_t gap_timeout_ns, std::size_t max_pending, SeqNum first_seq, HolePolicy policy,
                         SeqNum max_ahead)
    : gap_timeout_ns_(gap_timeout_ns), max_pending_(max_pending), next_(first_seq), policy_(policy), max_ahead_(max_ahead) {
    if (max_pending_ == 0) throw std::invalid_argument("max_pending must be > 0");
}

bool FeedArbiter::accept(const Tick& t, std::int64_t now_ns, std::vector<Tick>& out) {
    const SeqNum seq = t.seq;
    if (seq < next_ || pending_.count(seq) > 0) {
        ++duplicates_;
        return false;
    }
    if (seq - next_ > max_ahead_) {  // implausible: would open an enormous hole
        ++out_of_window_;
        return false;
    }
    if (seq == next_) {
        out.push_back(t);
        ++delivered_;
        ++next_;
        deliver_ready(out);
        return true;
    }
    // Early: there is a hole before it.
    pending_.emplace(seq, Held{t, now_ns});
    ++held_;
    if (pending_.size() > max_pending_) {  // bounded memory, whatever the policy
        ++overflows_;
        skip_hole(out);
    }
    return true;
}

void FeedArbiter::on_packet(const Tick& t, std::int64_t now_ns, std::vector<Tick>& out) { accept(t, now_ns, out); }

void FeedArbiter::on_recovered(const Tick& t, std::vector<Tick>& out) {
    const bool missing = t.seq >= next_ && pending_.count(t.seq) == 0;
    if (accept(t, 0, out) && missing) ++recovered_;
}

void FeedArbiter::on_timer(std::int64_t now_ns, std::vector<Tick>& out) {
    if (policy_ != HolePolicy::Skip) return;
    // Hard bound: nothing is held longer than the timeout, however the hole in front of it
    // shrank in the meantime. Several holes may expire at once.
    while (!pending_.empty() && now_ns - pending_.begin()->second.arrived_ns >= gap_timeout_ns_) skip_hole(out);
}

void FeedArbiter::skip_to(SeqNum seq, std::vector<Tick>& out) {
    while (!pending_.empty() && pending_.begin()->first < seq) skip_hole(out);
    if (next_ < seq) {
        lost_ += seq - next_;
        next_ = seq;
        deliver_ready(out);
    }
}

SeqRange FeedArbiter::hole(SeqNum known_last) const {
    if (!pending_.empty()) return SeqRange{next_, pending_.begin()->first - next_};
    if (known_last >= next_) return SeqRange{next_, known_last - next_ + 1};
    return SeqRange{};
}

std::int64_t FeedArbiter::oldest_wait_ns(std::int64_t now_ns) const {
    return pending_.empty() ? 0 : now_ns - pending_.begin()->second.arrived_ns;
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
        out.push_back(pending_.begin()->second.tick);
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
