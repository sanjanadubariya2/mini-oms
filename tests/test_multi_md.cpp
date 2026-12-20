// Multi-instrument market data: protocol v2, per-instrument sequence tracking, symbol-specific
// recovery, and the reproducible workload generator (upgrade Phase 6).
#include "check.h"
#include "csv_loader.h"
#include "md_protocol.h"
#include "multi_md.h"
#include "synthetic_md.h"
#include "time_util.h"

#include <algorithm>

#include <cstring>
#include <set>
#include <vector>

using namespace oms;

namespace {

InstrumentMaster three() {
    InstrumentMaster m;
    m.add("AAA", 5, 1, 10'000, DataOrigin::Synthetic);
    m.add("BBB", 5, 1, 20'000, DataOrigin::Synthetic);
    m.add("CCC", 5, 1, 30'000, DataOrigin::Synthetic);
    return m;
}

// Publisher, channel and receiver wired as DeskShard wires them: the exchange publishes every
// update; the receiver may not get it; the snapshot service advances once per packet.
struct Rig {
    InstrumentMaster master = three();
    SymbolPublisher  pub{master};
    SnapshotService  snaps{pub, 4};
    MultiFeedHandler feed;
    SeqNum           channel = 0;
    std::vector<SeqNum> seq = std::vector<SeqNum>(4, 0);  // per instrument, published
    explicit Rig(MultiFeedConfig c = {}) : feed(master, c, &snaps) {
        for (InstrumentId i = 1; i <= 3; ++i) feed.subscribe(i);
    }
    SymTick make(InstrumentId id) {
        SymTick t;
        t.channel_seq = ++channel;
        t.instrument = id;
        t.tick.seq = ++seq[id];
        const Price base = static_cast<Price>(id) * 10'000 + static_cast<Price>(t.tick.seq % 7) * 5;
        t.tick.ts_ns = static_cast<TimestampNs>(t.channel_seq) * 1'000;
        t.tick.bid = base;
        t.tick.ask = base + 5;
        t.tick.last = base + 5;
        t.tick.volume = 100;
        return t;
    }
    FeedOutcome deliver(const SymTick& t, bool received = true) {
        pub.on_publish(t);
        const FeedOutcome o = received ? feed.on_tick(t) : FeedOutcome::Dropped;
        snaps.advance();
        snaps.deliver(feed);
        return o;
    }
    FeedOutcome send(InstrumentId id, bool received = true) { return deliver(make(id), received); }
    // The receiver's state equals what the exchange published.
    bool matches(InstrumentId id) const {
        const MarketState& s = feed.state(id);
        const SymSnapshot p = pub.snapshot(id);
        return s.valid && s.last_seq == p.seq && s.bid == p.bid && s.ask == p.ask && s.last == p.last &&
               s.cum_volume == p.cum_volume && s.cum_notional == p.cum_notional && s.ts_ns == p.ts_ns;
    }
};

void test_wire_v2() {
    SymTick t;
    t.channel_seq = 77;
    t.instrument = 42;
    t.tick = Tick{9, 123'456, 1'000, 1'005, 1'005, 300};
    const MdPacketV2 p = encode_md_v2(t);
    unsigned char buf[sizeof p];
    std::memcpy(buf, &p, sizeof p);
    const auto back = decode_md_v2(buf, sizeof buf);
    CHECK(back && back->instrument == 42 && back->channel_seq == 77 && back->tick.seq == 9 && back->tick.volume == 300);
    CHECK(!decode_md_v2(buf, sizeof buf - 1));               // wrong length
    MdPacketV2 bad = p;
    bad.version = kMdVersion;                                // a version-1 header
    std::memcpy(buf, &bad, sizeof bad);
    CHECK(!decode_md_v2(buf, sizeof buf));
    bad = p;
    bad.magic = 0x1234;
    std::memcpy(buf, &bad, sizeof bad);
    CHECK(!decode_md_v2(buf, sizeof buf));
    bad = p;
    bad.type = MdType::EndOfSession;
    std::memcpy(buf, &bad, sizeof bad);
    CHECK(!decode_md_v2(buf, sizeof buf));
    // A version-1 decoder refuses version-2 bytes (length and version differ).
    std::memcpy(buf, &p, sizeof p);
    CHECK(!decode_md(buf, sizeof buf));
    CHECK(!decode_md(buf, sizeof(MdPacket)));
}

void test_loss_injection_is_a_pure_function() {
    std::uint64_t lost = 0;
    for (SeqNum s = 1; s <= 1'000'000; ++s) lost += channel_drops(9, s, 2'000) ? 1 : 0;
    CHECK(lost > 1'800 && lost < 2'200);  // 0.2% +- 10%
    CHECK(!channel_drops(9, 5, 0));
    CHECK(channel_drops(1, 1, 1'000'000));
    // Same answer whatever order the packets are asked about (shards read the channel independently).
    for (SeqNum s = 1'000; s > 0; --s) CHECK(channel_drops(3, s, 50'000) == channel_drops(3, s, 50'000));
}

void test_subscriptions_and_invalid_ids() {
    Rig r;
    r.feed.unsubscribe(3);
    CHECK(r.send(1) == FeedOutcome::Applied);
    CHECK(r.send(3) == FeedOutcome::NotSubscribed);
    SymTick bogus = r.make(1);
    bogus.instrument = 99;
    CHECK(r.feed.on_tick(bogus) == FeedOutcome::UnknownInstrument);
    bogus.instrument = kNoInstrument;
    CHECK(r.feed.on_tick(bogus) == FeedOutcome::UnknownInstrument);
    CHECK(r.feed.unknown_instrument() == 2 && r.feed.not_subscribed() == 1);
    CHECK(!r.feed.subscribe(0) && !r.feed.subscribe(4));
    CHECK(r.feed.phase(3) == SymPhase::Unsubscribed && !r.feed.usable(3));
}

void test_in_order_duplicates_and_bad_prices() {
    Rig r;
    for (int k = 0; k < 5; ++k) CHECK(r.send(1) == FeedOutcome::Applied);
    CHECK(r.matches(1));
    SymTick again = r.make(1);
    again.tick.seq = 3;  // already seen
    CHECK(r.feed.on_tick(again) == FeedOutcome::Duplicate);
    SymTick bad = r.make(2);  // BBB seq 1, crossed
    bad.tick.ask = bad.tick.bid - 5;
    CHECK(r.deliver(bad) == FeedOutcome::BadPrice);
    CHECK(!r.feed.usable(2));
    CHECK(r.send(2) == FeedOutcome::Applied && r.feed.usable(2));  // seq 2 follows: no gap
    CHECK(r.feed.stats(2).bad == 1 && r.feed.stats(2).gaps == 0);
}

// One instrument loses an update: only it recovers; the others never stop.
void test_symbol_specific_recovery() {
    Rig r;
    for (int k = 0; k < 3; ++k) {
        r.send(1);
        r.send(2);
    }
    r.send(1, false);                         // AAA seq 4 lost
    CHECK(r.send(2) == FeedOutcome::Applied);  // BBB unaffected
    CHECK(r.send(1) == FeedOutcome::Buffered); // AAA seq 5 reveals the gap
    CHECK(r.feed.phase(1) == SymPhase::Recovering && !r.feed.usable(1) && !r.feed.state(1).valid);
    CHECK(r.feed.usable(2));
    std::size_t applied_b = 0, buffered_a = 0;
    for (int k = 0; k < 6 && r.feed.phase(1) == SymPhase::Recovering; ++k) {
        applied_b += r.send(2) == FeedOutcome::Applied ? 1 : 0;
        if (r.feed.phase(1) == SymPhase::Recovering) buffered_a += r.send(1) == FeedOutcome::Buffered ? 1 : 0;
    }
    CHECK(applied_b >= 1);                       // BBB kept trading throughout
    CHECK(r.feed.phase(1) == SymPhase::Live);    // snapshot (taken at seq 5) + buffered updates
    CHECK(r.matches(1) && r.matches(2));
    const SymbolFeedStats& s = r.feed.stats(1);
    CHECK(s.gaps == 1 && s.recoveries == 1 && s.recovered == 1 && s.retries == 0);
    CHECK(s.replayed == buffered_a);             // every update buffered after the snapshot was applied
    CHECK(r.feed.stats(2).recoveries == 0);
    CHECK(r.send(1) == FeedOutcome::Applied && r.matches(1));
    CHECK(r.feed.channel_gaps() == 1);           // the channel sequence shows a loss, not whose
}

// Out of order: AAA seq 3 arrives before seq 2.
void test_out_of_order() {
    Rig r;
    r.send(1);
    const SymTick two = r.make(1);
    const SymTick three = r.make(1);
    r.pub.on_publish(two);
    r.pub.on_publish(three);
    CHECK(r.feed.on_tick(three) == FeedOutcome::Buffered);  // gap: 2 missing
    CHECK(r.feed.on_tick(two) == FeedOutcome::Duplicate);   // older than what is buffered
    CHECK(r.feed.channel_reordered() == 1);
    for (int k = 0; k < 5; ++k) {
        r.snaps.advance();
        r.snaps.deliver(r.feed);
    }
    CHECK(r.feed.phase(1) == SymPhase::Live && r.matches(1));
    CHECK(r.send(1) == FeedOutcome::Applied && r.matches(1));
}

// A second loss while recovering: the buffer cannot bridge, so a newer snapshot is requested.
void test_loss_during_recovery() {
    Rig r;
    r.snaps.set_delay(6);
    r.send(1);
    r.send(1, false);                           // seq 2 lost
    CHECK(r.send(1) == FeedOutcome::Buffered);  // seq 3: recovery starts, snapshot taken at 3
    r.send(1);                                  // 4 buffered
    r.send(1, false);                           // 5 lost: hole
    r.send(1);                                  // 6
    for (int k = 0; k < 20 && r.feed.phase(1) != SymPhase::Live; ++k) r.send(1);
    CHECK(r.feed.phase(1) == SymPhase::Live && r.matches(1));
    CHECK(r.feed.stats(1).retries == 1 && r.feed.stats(1).recovered == 1 && r.feed.stats(1).gaps == 2);
}

// Recovery buffer overflow: retried, then STALE; reset() recovers it explicitly.
void test_buffer_overflow_goes_stale_then_reset() {
    MultiFeedConfig c;
    c.buffer_capacity = 3;
    c.max_attempts = 2;
    Rig r(c);
    r.snaps.set_delay(10);  // longer than the buffer lasts on a busy instrument
    r.send(1);
    r.send(1, false);
    r.send(1);  // recovery starts
    for (int k = 0; k < 40 && r.feed.phase(1) == SymPhase::Recovering; ++k) r.send(1);
    CHECK(r.feed.phase(1) == SymPhase::Stale && !r.feed.state(1).valid && !r.feed.usable(1));
    const SymbolFeedStats& s = r.feed.stats(1);
    CHECK(s.overflows >= 2 && s.retries == 1 && s.stale_events == 1 && s.max_buffered == 3);
    CHECK(r.send(1) == FeedOutcome::Dropped);   // stale data is not used
    CHECK(r.send(2) == FeedOutcome::Applied);   // the others are unaffected
    r.snaps.set_delay(1);
    CHECK(r.feed.reset(1));
    for (int k = 0; k < 5 && r.feed.phase(1) != SymPhase::Live; ++k) r.send(1);
    CHECK(r.feed.phase(1) == SymPhase::Live && r.matches(1));
    CHECK(!r.feed.reset(1));  // only a stale instrument can be reset
}

void test_late_join_and_unsolicited_snapshot() {
    Rig r;
    r.feed.unsubscribe(2);
    for (int k = 0; k < 4; ++k) r.send(2);  // published before we subscribe
    r.feed.subscribe(2);
    CHECK(r.send(2) == FeedOutcome::Buffered);  // seq 5 first: earlier ones missed
    for (int k = 0; k < 6 && r.feed.phase(2) != SymPhase::Live; ++k) r.send(2);
    CHECK(r.feed.phase(2) == SymPhase::Live && r.matches(2));
    SymSnapshot s = r.pub.snapshot(1);
    CHECK(!r.feed.on_snapshot(s));  // AAA is not recovering
    CHECK(r.feed.unsolicited_snapshots() == 1);
}

// ---------------------------------------------------------------- workload generator

bool same_stream(const Workload& a, const Workload& b) {
    if (a.stream.size() != b.stream.size()) return false;
    for (std::size_t i = 0; i < a.stream.size(); ++i) {
        const SymTick &x = a.stream[i], &y = b.stream[i];
        if (x.channel_seq != y.channel_seq || x.instrument != y.instrument ||
            std::memcmp(&x.tick, &y.tick, sizeof(Tick)) != 0) {
            return false;
        }
    }
    return true;
}

void test_workload_reproducible_and_well_formed() {
    UniverseConfig c;
    c.synthetic_symbols = 50;
    c.messages = 20'000;
    const Workload a = make_workload(c), b = make_workload(c);
    CHECK(same_stream(a, b));
    c.seed = 2;
    CHECK(!same_stream(a, make_workload(c)));
    CHECK(a.master.size() == 50 && a.master.count(DataOrigin::Synthetic) == 50 && a.historical_updates == 0);
    std::vector<SeqNum> seq(51, 0);
    TimestampNs prev = 0;
    bool ok = true;
    for (std::size_t i = 0; i < a.stream.size(); ++i) {
        const SymTick& t = a.stream[i];
        ok = ok && t.channel_seq == i + 1 && t.instrument >= 1 && t.instrument <= 50;
        ok = ok && t.tick.seq == ++seq[t.instrument] && t.tick.ts_ns >= prev;
        ok = ok && t.tick.bid > 0 && t.tick.bid < t.tick.ask && t.tick.bid % 5 == 0 && t.tick.ask % 5 == 0;
        ok = ok && (t.tick.last == t.tick.bid || t.tick.last == t.tick.ask) && t.tick.volume > 0;
        prev = t.tick.ts_ns;
    }
    CHECK(ok);
    for (InstrumentId i = 1; i <= 50; ++i) CHECK(a.offered[i - 1] >= 1);
}

void test_workload_rates_uneven() {
    UniverseConfig c;
    c.synthetic_symbols = 50;
    c.messages = 50'000;
    const Workload z = make_workload(c);
    CHECK(z.offered.front() > 20 * z.offered.back());  // Zipf: rank 1 vs rank 50, ~50x expected
    c.skew = 0;
    const Workload u = make_workload(c);
    const auto mm = std::minmax_element(u.offered.begin(), u.offered.end());
    CHECK(*mm.second < 2 * *mm.first);                 // uniform: within 2x
}

void test_workload_marks_historical_data() {
    UniverseConfig c;
    c.synthetic_symbols = 3;
    c.messages = 300;
    for (SeqNum s = 1; s <= 10; ++s) {
        c.historical.push_back(Tick{100 + s, ist_to_utc_ns(20261210, 9 * 3600 + 15 * 60 + static_cast<std::int32_t>(s) * 60),
                                    130'000, 130'010, 130'005, 1'000});
    }
    const Workload w = make_workload(c);
    CHECK(w.master.at(1).origin == DataOrigin::Historical && w.master.at(1).symbol == "RELIANCE");
    CHECK(w.master.at(2).origin == DataOrigin::Synthetic);
    CHECK(w.historical_updates == 10 && w.synthetic_updates == 300 && w.offered[0] == 10);
    SeqNum expect = 0;
    for (const SymTick& t : w.stream) {
        if (t.instrument != 1) continue;
        CHECK(t.tick.seq == ++expect && t.tick.bid == 130'000 && t.tick.volume == 1'000);  // real prices kept
    }
    CHECK(ist_date(w.stream.front().tick.ts_ns) == 20261210);  // synthetic data placed on the real day
    CHECK(ist_seconds_of_day(ist_to_utc_ns(20261215, 33'300)) == 33'300 && ist_date(ist_to_utc_ns(20261215, 33'300)) == 20261215);
}

}  // namespace

int main() {
    test_wire_v2();
    test_loss_injection_is_a_pure_function();
    test_subscriptions_and_invalid_ids();
    test_in_order_duplicates_and_bad_prices();
    test_symbol_specific_recovery();
    test_out_of_order();
    test_loss_during_recovery();
    test_buffer_overflow_goes_stale_then_reset();
    test_late_join_and_unsolicited_snapshot();
    test_workload_reproducible_and_well_formed();
    test_workload_rates_uneven();
    test_workload_marks_historical_data();
    return check_summary("multi_md");
}
