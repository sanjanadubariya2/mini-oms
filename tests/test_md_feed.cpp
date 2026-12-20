// Wire format and A/B arbitration: pure logic, no sockets.

#include "check.h"
#include "feed_arbiter.h"
#include "md_protocol.h"

#include <cstring>
#include <vector>

namespace {

using namespace oms;

Tick tick(SeqNum seq) { return Tick{seq, static_cast<TimestampNs>(seq) * 1000, 99, 101, 100, 7}; }

std::vector<SeqNum> seqs(const std::vector<Tick>& ticks) {
    std::vector<SeqNum> out;
    for (const Tick& t : ticks) out.push_back(SeqNum{t.seq});  // a copy: Tick is packed
    return out;
}

constexpr std::int64_t kMs = 1'000'000;

// ---- protocol ---------------------------------------------------------------

void test_protocol_round_trip() {
    const MdPacket p = make_tick_packet(tick(42));
    unsigned char buf[sizeof(MdPacket)];
    std::memcpy(buf, &p, sizeof p);

    const auto d = decode_md(buf, sizeof buf);
    CHECK(d.has_value());
    CHECK(d->type == MdType::Tick);
    CHECK(d->tick.seq == 42 && d->tick.last == 100 && d->tick.volume == 7);

    const MdPacket end = make_end_packet(99);
    const auto e = decode_md(&end, sizeof end);
    CHECK(e && e->type == MdType::EndOfSession && e->tick.seq == 99);
}

void test_protocol_rejects_garbage() {
    MdPacket p = make_tick_packet(tick(1));
    CHECK(!decode_md(&p, sizeof p - 1));  // wrong size
    p.magic = 0x1234;
    CHECK(!decode_md(&p, sizeof p));
    p = make_tick_packet(tick(1));
    p.version = 9;
    CHECK(!decode_md(&p, sizeof p));
    p = make_tick_packet(tick(1));
    p.type = static_cast<MdType>(77);
    CHECK(!decode_md(&p, sizeof p));
}

// ---- arbiter ----------------------------------------------------------------

void test_in_order_passes_straight_through() {
    FeedArbiter arb;
    std::vector<Tick> out;
    for (SeqNum s = 1; s <= 5; ++s) arb.on_packet(tick(s), 0, out);
    CHECK((seqs(out) == std::vector<SeqNum>{1, 2, 3, 4, 5}));
    CHECK(arb.delivered() == 5 && arb.duplicates() == 0 && arb.lost() == 0 && !arb.waiting());
}

void test_second_line_copies_are_duplicates() {
    FeedArbiter arb;
    std::vector<Tick> out;
    for (SeqNum s = 1; s <= 3; ++s) {
        arb.on_packet(tick(s), 0, out);  // line A
        arb.on_packet(tick(s), 0, out);  // line B
    }
    CHECK((seqs(out) == std::vector<SeqNum>{1, 2, 3}));
    CHECK(arb.duplicates() == 3);
}

void test_hole_filled_by_other_line() {
    // Line A lost 3, and its 4 and 5 arrive before line B's copy of 3.
    FeedArbiter arb(10 * kMs);
    std::vector<Tick> out;
    arb.on_packet(tick(1), 0, out);
    arb.on_packet(tick(2), 0, out);
    arb.on_packet(tick(4), 1 * kMs, out);
    arb.on_packet(tick(5), 1 * kMs, out);
    CHECK((seqs(out) == std::vector<SeqNum>{1, 2}));  // 4, 5 held
    CHECK(arb.waiting());

    arb.on_packet(tick(3), 2 * kMs, out);             // line B fills the hole
    CHECK((seqs(out) == std::vector<SeqNum>{1, 2, 3, 4, 5}));
    CHECK(arb.held() == 2 && arb.lost() == 0 && !arb.waiting());
}

void test_hole_declared_lost_after_timeout() {
    FeedArbiter arb(10 * kMs);
    std::vector<Tick> out;
    arb.on_packet(tick(1), 0, out);
    arb.on_packet(tick(4), 0, out);  // 2 and 3 missing on every line
    arb.on_timer(9 * kMs, out);
    CHECK(out.size() == 1);          // still waiting
    arb.on_timer(10 * kMs, out);
    CHECK((seqs(out) == std::vector<SeqNum>{1, 4}));
    CHECK(arb.lost() == 2);

    arb.on_packet(tick(2), 11 * kMs, out);  // too late: already given up on
    CHECK(arb.duplicates() == 1 && out.size() == 2);
}

void test_hole_declared_lost_when_too_much_is_held() {
    FeedArbiter arb(1'000 * kMs, 3);
    std::vector<Tick> out;
    arb.on_packet(tick(1), 0, out);
    for (SeqNum s = 3; s <= 6; ++s) arb.on_packet(tick(s), 0, out);  // 4th held tick overflows
    CHECK((seqs(out) == std::vector<SeqNum>{1, 3, 4, 5, 6}));
    CHECK(arb.lost() == 1);
}

void test_first_packet_lost_is_detected() {
    FeedArbiter arb(10 * kMs);  // expects seq 1 first
    std::vector<Tick> out;
    arb.on_packet(tick(2), 0, out);
    CHECK(out.empty() && arb.waiting());
    arb.on_packet(tick(1), 1 * kMs, out);  // arrives from the other line
    CHECK((seqs(out) == std::vector<SeqNum>{1, 2}));
}

void test_finish_counts_tail_loss() {
    FeedArbiter arb(1'000 * kMs);
    std::vector<Tick> out;
    arb.on_packet(tick(1), 0, out);
    arb.on_packet(tick(3), 0, out);
    arb.finish(6, out);  // the exchange says it published up to 6
    CHECK((seqs(out) == std::vector<SeqNum>{1, 3}));
    CHECK(arb.lost() == 4);  // 2, 4, 5, 6
    CHECK(arb.next_expected() == 7);
}

}  // namespace

int main() {
    test_protocol_round_trip();
    test_protocol_rejects_garbage();
    test_in_order_passes_straight_through();
    test_second_line_copies_are_duplicates();
    test_hole_filled_by_other_line();
    test_hole_declared_lost_after_timeout();
    test_hole_declared_lost_when_too_much_is_held();
    test_first_packet_lost_is_detected();
    test_finish_counts_tail_loss();
    return check_summary("md_feed");
}
