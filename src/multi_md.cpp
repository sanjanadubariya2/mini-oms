#include "multi_md.h"

#include "rng.h"

#include <stdexcept>

namespace oms {

bool channel_drops(std::uint64_t seed, SeqNum channel_seq, std::uint32_t loss_ppm) {
    if (loss_ppm == 0) return false;
    const std::uint64_t h = mix64(seed * 0xD6E8'FEB8'6659'FD93ull ^ channel_seq);
    return static_cast<std::uint64_t>((static_cast<u128>(h) * 1'000'000u) >> 64) < loss_ppm;
}

const char* to_string(SymPhase p) {
    switch (p) {
        case SymPhase::Unsubscribed: return "unsubscribed";
        case SymPhase::Waiting:      return "waiting";
        case SymPhase::Live:         return "live";
        case SymPhase::Recovering:   return "recovering";
        case SymPhase::Stale:        return "stale";
    }
    return "unknown";
}

// ---------------------------------------------------------------- publisher and snapshot service

void SymbolPublisher::on_publish(const SymTick& t) {
    if (t.instrument < 1 || t.instrument > state_.size()) return;
    SymSnapshot& s = state_[t.instrument - 1];
    const Tick& k = t.tick;
    if (s.valid && k.seq <= s.seq) return;
    s.instrument = t.instrument;
    s.seq = k.seq;
    if (k.bid <= 0 || k.ask < k.bid || k.last <= 0) return;  // sequence consumed, prices not taken
    s.valid = true;
    s.ts_ns = k.ts_ns;
    s.bid = k.bid;
    s.ask = k.ask;
    s.last = k.last;
    s.cum_volume += k.volume;
    s.cum_notional += k.last * static_cast<Price>(k.volume);
}

SymSnapshot SymbolPublisher::snapshot(InstrumentId id) const {
    if (id < 1 || id > state_.size()) return SymSnapshot{};
    SymSnapshot s = state_[id - 1];
    s.instrument = id;
    return s;
}

void SnapshotService::request_snapshot(InstrumentId id) {
    ++requests_;
    if (head_ > 0 && head_ == pending_.size()) {  // everything delivered: reuse the storage
        pending_.clear();
        head_ = 0;
    }
    pending_.push_back(Pending{now_ + delay_, publisher_.snapshot(id)});
}

std::size_t SnapshotService::deliver(MultiFeedHandler& feed) {
    std::size_t n = 0;
    while (head_ < pending_.size() && pending_[head_].due <= now_) {
        const SymSnapshot s = pending_[head_].snap;  // copy: on_snapshot may request again (push_back)
        ++head_;
        feed.on_snapshot(s);
        ++n;
    }
    return n;
}

// ---------------------------------------------------------------- feed handler

MultiFeedHandler::MultiFeedHandler(const InstrumentMaster& master, MultiFeedConfig config, SnapshotRequester* requester)
    : config_(config), requester_(requester), syms_(master.size()) {
    if (config_.buffer_capacity == 0) config_.buffer_capacity = 1;
    if (config_.max_attempts == 0) config_.max_attempts = 1;
}

bool MultiFeedHandler::subscribe(InstrumentId id) {
    if (id < 1 || id > syms_.size()) return false;
    Sym& s = syms_[id - 1];
    if (s.phase == SymPhase::Unsubscribed) {
        s.phase = SymPhase::Waiting;
        s.buffer.reserve(config_.buffer_capacity);  // set-up, not the hot path
    }
    return true;
}

void MultiFeedHandler::unsubscribe(InstrumentId id) {
    if (id < 1 || id > syms_.size()) return;
    Sym& s = syms_[id - 1];
    s.phase = SymPhase::Unsubscribed;
    s.state.valid = false;
    s.seen = false;
    s.buffer.clear();
}

bool MultiFeedHandler::apply(Sym& s, const Tick& t) {
    s.state.last_seq = t.seq;  // consumed even if the prices are bad
    s.seen = true;
    if (t.bid <= 0 || t.ask < t.bid || t.last <= 0) {
        ++s.stats.bad;
        return false;
    }
    s.state.valid = true;
    s.state.ts_ns = t.ts_ns;
    s.state.bid = t.bid;
    s.state.ask = t.ask;
    s.state.last = t.last;
    s.state.cum_volume += t.volume;
    s.state.cum_notional += t.last * static_cast<Price>(t.volume);
    ++s.stats.applied;
    return true;
}

void MultiFeedHandler::request(InstrumentId id, Sym& s) {
    ++s.attempts;
    if (requester_) requester_->request_snapshot(id);
}

void MultiFeedHandler::start_recovery(InstrumentId id, Sym& s, const Tick& first) {
    s.phase = SymPhase::Recovering;
    s.state.valid = false;  // stale until the snapshot joins up
    s.broken = false;
    s.attempts = 0;
    s.buffer.clear();
    s.buffer.push_back(first);
    s.stats.max_buffered = std::max<std::uint64_t>(s.stats.max_buffered, 1);
    ++s.stats.recoveries;
    request(id, s);
}

FeedOutcome MultiFeedHandler::on_tick(const SymTick& m) {
    // Channel sequence: counted for every packet, whatever instrument it carries.
    if (seen_channel_) {
        if (m.channel_seq > last_channel_) {
            channel_gaps_ += m.channel_seq - last_channel_ - 1;
            last_channel_ = m.channel_seq;
        } else {
            ++channel_reordered_;
        }
    } else {
        seen_channel_ = true;
        last_channel_ = m.channel_seq;
    }

    const InstrumentId id = m.instrument;
    if (id < 1 || id > syms_.size()) {
        ++unknown_;
        return FeedOutcome::UnknownInstrument;
    }
    Sym& s = syms_[id - 1];
    const Tick& t = m.tick;
    switch (s.phase) {
        case SymPhase::Unsubscribed:
            ++not_subscribed_;
            return FeedOutcome::NotSubscribed;

        case SymPhase::Waiting:
            if (t.seq == 1) {
                s.phase = SymPhase::Live;
                return apply(s, t) ? FeedOutcome::Applied : FeedOutcome::BadPrice;
            }
            // Joined after the start: the earlier updates were missed. Same as a gap.
            s.stats.gaps += t.seq - 1;
            start_recovery(id, s, t);
            return FeedOutcome::Buffered;

        case SymPhase::Live:
            if (t.seq <= s.state.last_seq) {
                ++s.stats.duplicates;
                return FeedOutcome::Duplicate;
            }
            if (t.seq != s.state.last_seq + 1) {
                s.stats.gaps += t.seq - s.state.last_seq - 1;
                start_recovery(id, s, t);
                return FeedOutcome::Buffered;
            }
            return apply(s, t) ? FeedOutcome::Applied : FeedOutcome::BadPrice;

        case SymPhase::Recovering: {
            const SeqNum newest = s.buffer.empty() ? s.state.last_seq : s.buffer.back().seq;
            if (!s.buffer.empty() && t.seq <= newest) {
                ++s.stats.duplicates;
                return FeedOutcome::Duplicate;
            }
            if (!s.buffer.empty() && t.seq != newest + 1) {
                // Another update of this instrument was lost while it recovers: the buffer can no
                // longer bridge the snapshot to the live stream. Keep only what follows the hole;
                // the outstanding snapshot will not join up, so a newer one is requested when it
                // arrives (or the instrument goes STALE).
                s.stats.gaps += t.seq - newest - 1;
                s.broken = true;
                s.buffer.clear();
            } else if (s.buffer.size() >= config_.buffer_capacity) {
                // Bounded: drop what was buffered; same consequence as a hole.
                if (!s.broken) ++s.stats.overflows;
                s.broken = true;
                s.buffer.clear();
            }
            s.buffer.push_back(t);
            s.stats.max_buffered = std::max<std::uint64_t>(s.stats.max_buffered, s.buffer.size());
            return FeedOutcome::Buffered;
        }

        case SymPhase::Stale:
            s.state.last_seq = std::max(s.state.last_seq, SeqNum{t.seq});  // a copy: Tick is packed
            ++s.stats.dropped;
            return FeedOutcome::Dropped;
    }
    return FeedOutcome::Dropped;
}

bool MultiFeedHandler::on_snapshot(const SymSnapshot& snap) {
    const InstrumentId id = snap.instrument;
    if (id < 1 || id > syms_.size() || syms_[id - 1].phase != SymPhase::Recovering) {
        ++unsolicited_;
        return false;
    }
    Sym& s = syms_[id - 1];
    // Updates the snapshot already includes are dropped from the front of the buffer.
    std::size_t first = 0;
    while (first < s.buffer.size() && s.buffer[first].seq <= snap.seq) ++first;
    const bool joins = !s.broken && snap.valid &&
                       (first == s.buffer.size() || s.buffer[first].seq == snap.seq + 1);
    if (!joins) {
        if (s.attempts >= config_.max_attempts) {
            s.phase = SymPhase::Stale;
            s.state.valid = false;
            s.buffer.clear();
            ++s.stats.stale_events;
            return false;
        }
        ++s.stats.retries;
        s.broken = false;
        s.buffer.clear();  // the next snapshot is taken now: newer than anything buffered
        request(id, s);
        return false;
    }
    s.state.valid = true;
    s.state.last_seq = snap.seq;
    s.state.ts_ns = snap.ts_ns;
    s.state.bid = snap.bid;
    s.state.ask = snap.ask;
    s.state.last = snap.last;
    s.state.cum_volume = snap.cum_volume;
    s.state.cum_notional = snap.cum_notional;
    s.seen = true;
    for (std::size_t i = first; i < s.buffer.size(); ++i) {
        const Tick& t = s.buffer[i];
        if (t.seq != s.state.last_seq + 1) throw std::logic_error("recovery buffer is not contiguous");  // by construction
        apply(s, t);
        ++s.stats.replayed;
    }
    s.buffer.clear();
    s.phase = SymPhase::Live;
    ++s.stats.recovered;
    return true;
}

bool MultiFeedHandler::reset(InstrumentId id) {
    if (id < 1 || id > syms_.size() || syms_[id - 1].phase != SymPhase::Stale) return false;
    Sym& s = syms_[id - 1];
    s.phase = SymPhase::Recovering;
    s.broken = false;
    s.attempts = 0;
    s.buffer.clear();
    ++s.stats.recoveries;
    request(id, s);
    return true;
}

SymbolFeedStats MultiFeedHandler::totals() const {
    SymbolFeedStats t;
    for (const Sym& s : syms_) {
        t.applied += s.stats.applied;
        t.gaps += s.stats.gaps;
        t.duplicates += s.stats.duplicates;
        t.bad += s.stats.bad;
        t.recoveries += s.stats.recoveries;
        t.recovered += s.stats.recovered;
        t.retries += s.stats.retries;
        t.overflows += s.stats.overflows;
        t.stale_events += s.stats.stale_events;
        t.replayed += s.stats.replayed;
        t.dropped += s.stats.dropped;
        t.max_buffered = std::max(t.max_buffered, s.stats.max_buffered);
    }
    return t;
}

std::size_t MultiFeedHandler::count(SymPhase p) const {
    std::size_t n = 0;
    for (const Sym& s : syms_) n += s.phase == p ? 1 : 0;
    return n;
}

}  // namespace oms
