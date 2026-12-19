// Phase 3: market-data recovery. Unit tests of the state machine against a scripted channel,
// then the whole path over real sockets: UDP lines into MdReceiver, holes recovered over TCP
// from MdRecoveryServer (served on a helper thread; the receiver loop runs on this one).

#include "check.h"
#include "feed_arbiter.h"
#include "feed_handler.h"
#include "md_publisher.h"
#include "md_receiver.h"
#include "md_recovery.h"
#include "pipeline.h"
#include "strategy.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <random>
#include <thread>
#include <vector>

namespace {

using namespace oms;
using namespace std::chrono_literals;

constexpr std::int64_t kMs = 1'000'000;

Tick tick(SeqNum s) { return Tick{s, static_cast<TimestampNs>(s) * 1'000, 995, 1'005, 1'000, 10}; }

bool strictly_increasing(const std::vector<Tick>& v) {
    for (std::size_t i = 1; i < v.size(); ++i) {
        if (v[i].seq <= v[i - 1].seq) return false;
    }
    return true;
}

struct FakeChannel final : RecoveryChannel {
    struct Req {
        bool          snapshot;
        std::uint32_t id;
        SeqNum        from;
        std::uint32_t count;
    };
    std::vector<Req> reqs;
    bool up = true;
    bool request_retransmit(std::uint32_t id, SeqNum from, std::uint32_t count) override {
        if (up) reqs.push_back(Req{false, id, from, count});
        return up;
    }
    bool request_snapshot(std::uint32_t id) override {
        if (up) reqs.push_back(Req{true, id, 0, 0});
        return up;
    }
};

FeedRecoveryConfig fast() {
    FeedRecoveryConfig c;
    c.ab_wait_ns = 2 * kMs;
    c.request_timeout_ns = 50 * kMs;
    c.snapshot_retry_ns = 20 * kMs;
    return c;
}

// ---------------------------------------------------------------- arbiter (B8)

void test_arbiter_hard_wait_bound() {
    FeedArbiter a(10 * kMs);  // Skip policy
    std::vector<Tick> out;
    a.on_packet(tick(1), 0, out);
    a.on_packet(tick(3), 0, out);       // hole at 2, waiting since t=0
    a.on_packet(tick(5), 8 * kMs, out); // another hole at 4
    a.on_packet(tick(2), 9 * kMs, out); // first hole filled: 2, 3 out; 5 still held since t=8
    CHECK(out.size() == 3);
    a.on_timer(17 * kMs, out);          // 5 has waited 9 ms: not yet
    CHECK(out.size() == 3);
    a.on_timer(18 * kMs, out);          // 10 ms since 5 arrived: give up on 4
    CHECK(out.size() == 4 && a.lost() == 1 && a.pending() == 0);
}

void test_arbiter_drops_implausible_seq() {
    FeedArbiter a(10 * kMs, 1'024, 1, HolePolicy::Skip, 1'000);
    std::vector<Tick> out;
    a.on_packet(tick(1), 0, out);
    a.on_packet(tick(5'000'000), 0, out);  // corrupt / foreign: not a hole of 5 million
    a.on_packet(tick(2), 0, out);
    CHECK(out.size() == 2 && a.out_of_window() == 1 && a.pending() == 0 && a.lost() == 0);
}

void test_hold_policy_never_times_out() {
    FeedArbiter a(1 * kMs, 1'024, 1, HolePolicy::Hold);
    std::vector<Tick> out;
    a.on_packet(tick(1), 0, out);
    a.on_packet(tick(3), 0, out);
    a.on_timer(1'000 * kMs, out);
    CHECK(out.size() == 1 && a.pending() == 1 && a.hole().from == 2 && a.hole().count == 1);
}

// ---------------------------------------------------------------- state machine

// Out of order and with a hole: the hole is asked for exactly, filled, and everything comes
// out once, in order.
void test_retransmit_fills_hole() {
    FeedArbiter a;
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());
    std::vector<Tick> out;
    for (SeqNum s : {1, 2, 6, 4, 7}) a.on_packet(tick(s), 0, out);  // 3 and 5 missing, 4 early
    r.on_timer(1 * kMs, out);
    CHECK(ch.reqs.empty());  // the other line still has time
    r.on_timer(3 * kMs, out);
    CHECK(ch.reqs.size() == 1 && !ch.reqs[0].snapshot && ch.reqs[0].from == 3 && ch.reqs[0].count == 1);
    CHECK(r.state() == FeedState::Retransmitting);
    r.on_recovered(ch.reqs[0].id, tick(3), out);
    r.on_retransmit_done(ch.reqs[0].id, RecoveryStatus::Ok, 4 * kMs, out);
    CHECK(r.state() == FeedState::Live);
    r.on_timer(10 * kMs, out);  // the next hole (5)
    CHECK(ch.reqs.size() == 2 && ch.reqs[1].from == 5 && ch.reqs[1].count == 1);
    r.on_recovered(ch.reqs[1].id, tick(5), out);
    r.on_retransmit_done(ch.reqs[1].id, RecoveryStatus::Ok, 11 * kMs, out);
    CHECK(out.size() == 7 && strictly_increasing(out) && a.lost() == 0 && a.recovered() == 2);
    CHECK(r.stats().recoveries == 2 && r.stats().recovered_ticks == 2);
}

// A refused retransmission escalates to a snapshot; the gap is then counted lost.
void test_out_of_window_falls_back_to_snapshot() {
    FeedArbiter a;
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());
    std::vector<Tick> out;
    for (SeqNum s : {1, 5, 6}) a.on_packet(tick(s), 0, out);
    r.on_timer(3 * kMs, out);
    r.on_retransmit_done(ch.reqs[0].id, RecoveryStatus::OutOfWindow, 4 * kMs, out);
    CHECK(r.state() == FeedState::Snapshotting && ch.reqs.size() == 2 && ch.reqs[1].snapshot);
    r.on_snapshot(ch.reqs[1].id, RecoveryStatus::Ok, tick(7), 5 * kMs, out);
    CHECK(r.state() == FeedState::Live && a.next_expected() == 8 && a.lost() == 3);
    CHECK(out.size() == 4 && strictly_increasing(out));  // 1, 5, 6, 7
}

// No recovery possible: Stale (and says so) until a snapshot retry works.
void test_stale_until_snapshot_succeeds() {
    FeedArbiter a;
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());
    std::vector<Tick> out;
    for (SeqNum s : {1, 3}) a.on_packet(tick(s), 0, out);
    ch.up = false;  // the recovery service is unreachable
    r.on_timer(3 * kMs, out);
    CHECK(r.stale() && r.stats().stale_episodes == 1);
    r.on_timer(10 * kMs, out);  // retry not due yet
    ch.up = true;
    r.on_timer(30 * kMs, out);  // retry: snapshot asked
    CHECK(r.stale() && ch.reqs.size() == 1 && ch.reqs[0].snapshot);
    r.on_snapshot(ch.reqs[0].id, RecoveryStatus::Unavailable, Tick{}, 31 * kMs, out);
    CHECK(r.stale());
    r.on_timer(60 * kMs, out);
    r.on_snapshot(ch.reqs.back().id, RecoveryStatus::Ok, tick(4), 61 * kMs, out);
    CHECK(!r.stale() && r.state() == FeedState::Live && r.stats().stale_episodes == 1);
    CHECK(out.size() == 3 && a.lost() == 1);  // 1, 3, 4 (2 is gone)
}

// A request that is never answered times out and escalates; late answers are ignored.
void test_timeouts_and_late_answers() {
    FeedArbiter a;
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());
    std::vector<Tick> out;
    for (SeqNum s : {1, 3}) a.on_packet(tick(s), 0, out);
    r.on_timer(3 * kMs, out);
    const auto first = ch.reqs[0].id;
    r.on_timer(60 * kMs, out);  // 50 ms passed: timed out
    CHECK(r.state() == FeedState::Snapshotting && r.stats().timeouts == 1);
    r.on_retransmit_done(first, RecoveryStatus::Ok, 61 * kMs, out);  // too late: no effect on state
    CHECK(r.state() == FeedState::Snapshotting);
    r.on_recovered(first, tick(2), out);  // but its data is still good data
    CHECK(out.size() == 3 && a.lost() == 0);
    r.on_snapshot(ch.reqs[1].id, RecoveryStatus::Ok, tick(3), 62 * kMs, out);
    CHECK(r.state() == FeedState::Live && out.size() == 3 && strictly_increasing(out));
}

// The recovery buffer is bounded: while a retransmission is outstanding, more held ticks than
// it can take force the hole to be skipped, and recovery resynchronises with a snapshot.
void test_recovery_buffer_overflow() {
    FeedArbiter a(10 * kMs, 4, 1, HolePolicy::Hold);
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());
    std::vector<Tick> out;
    for (SeqNum s : {1, 2, 4, 5}) a.on_packet(tick(s), 0, out);
    r.on_timer(3 * kMs, out);
    CHECK(r.state() == FeedState::Retransmitting);
    std::size_t peak = 0;
    for (SeqNum s = 6; s <= 8; ++s) {
        a.on_packet(tick(s), 4 * kMs, out);
        peak = std::max(peak, a.pending());
    }
    CHECK(peak <= 4 && a.overflows() == 1 && a.lost() == 1);  // 4..8 released, 3 given up on
    r.on_timer(5 * kMs, out);
    CHECK(r.state() == FeedState::Snapshotting && r.stats().retransmit_failed == 1);
    r.on_recovered(ch.reqs[0].id, tick(3), out);  // the old answer: now a duplicate
    r.on_snapshot(ch.reqs[1].id, RecoveryStatus::Ok, tick(8), 6 * kMs, out);
    CHECK(r.state() == FeedState::Live && out.size() == 7 && strictly_increasing(out) && a.duplicates() >= 1);
}

// Regression: a hole nobody can fill (the server has not published it, or its snapshot is
// older than what we hold) must not turn into a request storm. It goes Stale and retries at
// the snapshot retry interval.
void test_unfillable_hole_does_not_loop() {
    FeedArbiter a;
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());  // retry every 20 ms
    std::vector<Tick> out;
    a.skip_to(100, out);
    a.on_packet(tick(101), 0, out);  // hole at 100
    const std::uint64_t lost_before = a.lost();  // the 99 skipped to get here
    std::int64_t now = 3 * kMs;
    for (int i = 0; i < 1'000; ++i, now += 100'000) {  // 100 ms of timer ticks every 0.1 ms
        r.on_timer(now, out);
        if (ch.reqs.empty()) continue;
        const auto& q = ch.reqs.back();
        if (!q.snapshot && r.state() == FeedState::Retransmitting) {
            r.on_retransmit_done(q.id, RecoveryStatus::OutOfWindow, now, out);
        } else if (q.snapshot && (r.state() == FeedState::Snapshotting || r.stale())) {
            r.on_snapshot(q.id, RecoveryStatus::Ok, tick(50), now, out);  // older than the hole
        }
    }
    CHECK(r.stale() && r.stats().snapshot_too_old >= 1);
    CHECK(ch.reqs.size() <= 10);  // about one per 20 ms retry, not thousands
    CHECK(a.lost() == lost_before && out.empty());  // nothing invented, nothing skipped
}

// The end of the session is known and the last ticks never came on either line.
void test_missing_tail() {
    FeedArbiter a;
    FakeChannel ch;
    FeedRecovery r(a, ch, fast());
    std::vector<Tick> out;
    for (SeqNum s : {1, 2, 3}) a.on_packet(tick(s), 0, out);
    r.set_last_seq(6, 0);
    r.on_timer(3 * kMs, out);
    CHECK(ch.reqs.size() == 1 && ch.reqs[0].from == 4 && ch.reqs[0].count == 3);
    for (SeqNum s = 4; s <= 6; ++s) r.on_recovered(ch.reqs[0].id, tick(s), out);
    r.on_retransmit_done(ch.reqs[0].id, RecoveryStatus::Ok, 4 * kMs, out);
    CHECK(out.size() == 6 && r.state() == FeedState::Live && a.next_expected() == 7);
}

// Stale data stops the strategy, without stopping the bookkeeping.
void test_stale_feed_stops_trading() {
    FeedHandler f;
    CHECK(f.on_tick(tick(1)) && f.state().valid);
    f.set_data_stale(true);
    CHECK(!f.state().valid && !f.on_tick(tick(2)) && f.state().last_seq == 2 && f.stale_ticks() == 1);
    f.set_data_stale(false);
    CHECK(f.state().valid && f.on_tick(tick(3)));

    PeriodicStrategy s(Side::Buy, 1, 10);
    RiskLimits l;
    l.max_long_qty = l.max_short_qty = 1'000;
    Pipeline p(s, l);
    p.on_tick(tick(1));
    p.set_market_stale(true);
    p.on_tick(tick(2));
    p.on_tick(tick(3));
    p.set_market_stale(false);
    p.on_tick(tick(4));
    CHECK(p.oms().stats().orders == 2);  // ticks 1 and 4 only
}

// ---------------------------------------------------------------- over real sockets

constexpr SeqNum kTicks = 400;

// Publishes 1..kTicks on two lines; drop(seq, line) says which copies the "network" loses.
// Every tick is recorded by the recovery server first, as the exchange does.
void publish(MdRecoveryServer& srv, const std::vector<std::uint16_t>& ports,
             const std::function<bool(SeqNum, int)>& drop) {
    MdPublisher a({{"A", "127.0.0.1", ports[0], 0.0, ""}}, 1);
    MdPublisher b({{"B", "127.0.0.1", ports[1], 0.0, ""}}, 1);
    for (SeqNum s = 1; s <= kTicks; ++s) {
        srv.record(tick(s));
        if (!drop(s, 0)) a.publish(tick(s));
        if (!drop(s, 1)) b.publish(tick(s));
    }
    a.end_session(kTicks);
    b.end_session(kTicks);
}

struct Received {
    std::vector<Tick> ticks;
    std::vector<bool> stale_changes;
};

Received receive(MdReceiver& rx, MdRecoveryServer& srv, const std::function<void(MdRecoveryServer&, int)>& script = {}) {
    std::atomic<bool> stop{false};
    std::thread server([&] {
        for (int ms = 0; !stop; ++ms) {
            if (script) script(srv, ms);
            srv.poll(1ms);
        }
    });
    Received r;
    rx.set_stale_callback([&](bool s) { r.stale_changes.push_back(s); });
    rx.run([&](const Tick& t, std::int64_t) { r.ticks.push_back(t); }, 2'000, 2'000);
    stop = true;
    server.join();
    return r;
}

void test_one_line_dead_needs_no_recovery() {
    MdRecoveryServer srv(0);
    MdReceiver rx({0, 0});
    rx.enable_recovery("127.0.0.1", srv.port());
    publish(srv, rx.ports(), [](SeqNum, int line) { return line == 0; });  // line A is down
    const Received r = receive(rx, srv);
    CHECK(r.ticks.size() == kTicks && strictly_increasing(r.ticks));
    CHECK(rx.packets(0) == 3 && rx.arbiter().lost() == 0);  // only its 3 end-of-session messages
    CHECK(rx.recovery()->stats().retransmit_requests == 0 && srv.stats().connections == 0);
}

void test_both_lines_lossy_all_recovered() {
    MdRecoveryServer srv(0);
    MdReceiver rx({0, 0});
    rx.enable_recovery("127.0.0.1", srv.port());
    std::mt19937_64 rng(42);
    std::uniform_real_distribution<double> u(0, 1);
    std::uint64_t lost_on_both = 0;
    std::vector<bool> on_a(kTicks + 1);
    publish(srv, rx.ports(), [&](SeqNum s, int line) {  // 20% independent loss on each line
        const bool d = u(rng) < 0.2;
        if (line == 0) on_a[s] = d;
        else if (d && on_a[s]) ++lost_on_both;
        return d;
    });
    CHECK(lost_on_both > 0);  // some ticks only the recovery service can supply
    const Received r = receive(rx, srv);
    CHECK(r.ticks.size() == kTicks && strictly_increasing(r.ticks));
    CHECK(rx.arbiter().lost() == 0);
    CHECK(rx.recovery()->stats().recovered_ticks > 0 && srv.stats().ticks_resent > 0);
    CHECK(rx.recovery()->state() == FeedState::Live && r.stale_changes.empty());
}

void test_lost_tail_recovered_after_end_of_session() {
    MdRecoveryServer srv(0);
    MdReceiver rx({0, 0});
    rx.enable_recovery("127.0.0.1", srv.port());
    publish(srv, rx.ports(), [](SeqNum s, int) { return s > kTicks - 5; });  // last 5 gone on both
    const Received r = receive(rx, srv);
    CHECK(r.ticks.size() == kTicks && r.ticks.back().seq == kTicks && rx.arbiter().lost() == 0);
    CHECK(rx.recovery()->stats().recovered_ticks == 5);
}

// The server keeps only 10 ticks: an old hole cannot be replayed. The snapshot resynchronises;
// the gap is lost (and counted), and the feed is never stale.
void test_out_of_window_snapshot_over_tcp() {
    MdRecoveryServer srv(0, 10);
    MdReceiver rx({0, 0});
    rx.enable_recovery("127.0.0.1", srv.port());
    publish(srv, rx.ports(), [](SeqNum s, int) { return s >= 5 && s <= 8; });
    const Received r = receive(rx, srv);
    CHECK(strictly_increasing(r.ticks) && r.ticks.back().seq == kTicks);
    CHECK(rx.arbiter().lost() == 4 && r.ticks.size() == kTicks - 4);
    CHECK(srv.stats().out_of_window == 1 && rx.recovery()->stats().snapshots_applied == 1);
    CHECK(r.stale_changes.empty());
}

// Neither retransmission (window) nor snapshot (service broken) works: the feed goes stale,
// tells the consumer, and becomes trusted again once a snapshot retry succeeds.
void test_unrecoverable_gap_marks_feed_stale() {
    MdRecoveryServer srv(0, 10);
    srv.set_snapshots_enabled(false);
    MdReceiver rx({0, 0});
    FeedRecoveryConfig c;
    c.snapshot_retry_ns = 50 * kMs;
    rx.enable_recovery("127.0.0.1", srv.port(), c);
    publish(srv, rx.ports(), [](SeqNum s, int) { return s >= 5 && s <= 8; });
    const Received r = receive(rx, srv, [](MdRecoveryServer& s, int ms) {
        if (ms == 150) s.set_snapshots_enabled(true);  // the snapshot service comes back
    });
    CHECK(r.stale_changes.size() == 2 && r.stale_changes[0] && !r.stale_changes[1]);
    CHECK(rx.recovery()->stats().stale_episodes == 1 && srv.stats().refused >= 1);
    CHECK(strictly_increasing(r.ticks) && r.ticks.back().seq == kTicks && rx.arbiter().lost() == 4);
}

// Multicast on the loopback interface: the same feed through groups.
void test_multicast_lines() {
    const std::uint16_t port = 30'777;
    MdReceiver rx({MdLineSpec{port, "239.255.42.1", "127.0.0.1"}, MdLineSpec{port + 1, "239.255.42.2", "127.0.0.1"}},
                  10 * kMs);
    MdLineConfig a{"A", "239.255.42.1", port, 0.3, "127.0.0.1"};
    MdLineConfig b{"B", "239.255.42.2", static_cast<std::uint16_t>(port + 1), 0.0, "127.0.0.1"};
    MdPublisher pub({a, b}, 9);
    for (SeqNum s = 1; s <= kTicks; ++s) pub.publish(tick(s));
    pub.end_session(kTicks);
    std::vector<Tick> got;
    CHECK(rx.run([&](const Tick& t, std::int64_t) { got.push_back(t); }, 2'000, 2'000));
    CHECK(got.size() == kTicks && strictly_increasing(got) && rx.packets(0) > 0 && rx.packets(1) > 0);
    CHECK(pub.stats(0).dropped > 0 && rx.arbiter().lost() == 0);
}

}  // namespace

int main() {
    test_arbiter_hard_wait_bound();
    test_arbiter_drops_implausible_seq();
    test_hold_policy_never_times_out();
    test_retransmit_fills_hole();
    test_out_of_window_falls_back_to_snapshot();
    test_stale_until_snapshot_succeeds();
    test_timeouts_and_late_answers();
    test_recovery_buffer_overflow();
    test_unfillable_hole_does_not_loop();
    test_missing_tail();
    test_stale_feed_stops_trading();
    test_one_line_dead_needs_no_recovery();
    test_both_lines_lossy_all_recovered();
    test_lost_tail_recovered_after_end_of_session();
    test_out_of_window_snapshot_over_tcp();
    test_unrecoverable_gap_marks_feed_stale();
    test_multicast_lines();
    return check_summary("md_recovery");
}
