#include "check.h"
#include "feed_handler.h"

namespace {

using namespace oms;

Tick tick(SeqNum seq, Price bid, Price ask, Price last, std::uint32_t vol = 100) {
    return Tick{seq, static_cast<TimestampNs>(seq) * 1000, bid, ask, last, vol};
}

void test_applies_and_normalizes() {
    FeedHandler fh;
    CHECK(!fh.state().valid);
    CHECK(fh.on_tick(tick(1, 995, 1005, 1000, 100)));
    CHECK(fh.state().valid);
    CHECK(fh.state().bid == 995 && fh.state().ask == 1005 && fh.state().last == 1000);
    CHECK(fh.state().mid() == 1000 && fh.state().spread() == 10);

    CHECK(fh.on_tick(tick(2, 1095, 1105, 1100, 300)));
    CHECK(fh.state().cum_volume == 400);
    CHECK(fh.state().vwap() == 1075);  // (1000*100 + 1100*300) / 400
    CHECK(fh.applied() == 2 && fh.gaps() == 0);
}

void test_counts_gaps() {
    FeedHandler fh;
    CHECK(fh.on_tick(tick(1, 1, 2, 1)));
    CHECK(fh.on_tick(tick(5, 1, 2, 1)));  // 2, 3, 4 missing
    CHECK(fh.gaps() == 3);
    CHECK(fh.on_tick(tick(6, 1, 2, 1)));
    CHECK(fh.gaps() == 3);
}

void test_first_tick_mid_stream_is_not_a_gap() {
    FeedHandler fh;
    CHECK(fh.on_tick(tick(1000, 1, 2, 1)));  // joined late: no gap
    CHECK(fh.gaps() == 0);
}

void test_drops_stale_and_duplicates() {
    FeedHandler fh;
    CHECK(fh.on_tick(tick(10, 995, 1005, 1000)));
    CHECK(!fh.on_tick(tick(10, 1, 2, 1)));  // duplicate
    CHECK(!fh.on_tick(tick(9, 1, 2, 1)));   // older
    CHECK(fh.stale() == 2);
    CHECK(fh.state().last == 1000);         // state untouched
}

void test_drops_bad_prices() {
    FeedHandler fh;
    CHECK(!fh.on_tick(tick(1, 0, 10, 5)));      // bid <= 0
    CHECK(!fh.on_tick(tick(2, 20, 10, 15)));    // crossed book
    CHECK(fh.bad() == 2);
    CHECK(!fh.state().valid);
    CHECK(fh.on_tick(tick(3, 9, 11, 10)));
    CHECK(fh.gaps() == 0);                      // bad ticks still consumed their seq
}

}  // namespace

int main() {
    test_applies_and_normalizes();
    test_counts_gaps();
    test_first_tick_mid_stream_is_not_a_gap();
    test_drops_stale_and_duplicates();
    test_drops_bad_prices();
    return check_summary("feed_handler");
}
