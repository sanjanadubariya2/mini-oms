// OrderBook: the data structure alone (price levels, FIFO queues, ids, matching).

#include "check.h"
#include "order_book.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <vector>

using namespace oms;

namespace {

constexpr SessionId kA = 1, kB = 2, kC = 3;

// Deterministic, portable pseudo-random numbers (std distributions differ between libraries).
struct SplitMix64 {
    std::uint64_t s;
    std::uint64_t next() {
        std::uint64_t z = (s += 0x9E37'79B9'7F4A'7C15ull);
        z = (z ^ (z >> 30)) * 0xBF58'476D'1CE4'E5B9ull;
        z = (z ^ (z >> 27)) * 0x94D0'49BB'1331'11EBull;
        return z ^ (z >> 31);
    }
    std::int64_t in(std::int64_t lo, std::int64_t hi) {  // [lo, hi]
        return lo + static_cast<std::int64_t>(next() % static_cast<std::uint64_t>(hi - lo + 1));
    }
};

void test_empty_book() {
    OrderBook b;
    CHECK(!b.best_bid() && !b.best_ask());
    CHECK(b.orders() == 0 && b.levels(Side::Buy) == 0);
    std::vector<BookEvent> ev;
    CHECK(b.match(Side::Buy, std::nullopt, 10, kA, ev) == 0);  // nothing to trade with
    CHECK(ev.empty());
    CHECK(!b.cancel(0) && !b.cancel(12345));
}

void test_best_prices_and_depth() {
    OrderBook b;
    b.add(kA, 1, Side::Buy, 9'990, 10);
    b.add(kA, 2, Side::Buy, 9'995, 20);
    b.add(kB, 3, Side::Buy, 9'995, 5);
    b.add(kA, 4, Side::Sell, 10'005, 7);
    b.add(kB, 5, Side::Sell, 10'010, 3);
    CHECK(*b.best_bid() == 9'995);   // highest bid
    CHECK(*b.best_ask() == 10'005);  // lowest ask
    CHECK(b.depth_at(Side::Buy, 9'995) == 25);
    CHECK(b.depth_at(Side::Buy, 9'990) == 10);
    CHECK(b.depth_at(Side::Sell, 10'000) == 0);
    CHECK(b.levels(Side::Buy) == 2 && b.levels(Side::Sell) == 2);
    CHECK(b.orders() == 5);
}

void test_price_then_time_priority() {
    OrderBook b;
    b.add(kA, 1, Side::Sell, 10'100, 10);  // same price: A, then B, then C
    b.add(kB, 2, Side::Sell, 10'100, 10);
    b.add(kC, 3, Side::Sell, 10'100, 10);
    b.add(kC, 4, Side::Sell, 10'000, 10);  // better price, arrived last: still first
    std::vector<BookEvent> ev;
    CHECK(b.match(Side::Buy, std::nullopt, 25, 9, ev) == 25);
    CHECK(ev.size() == 3);
    CHECK(ev[0].maker.cl_id == 4 && ev[0].px == 10'000 && ev[0].qty == 10);
    CHECK(ev[1].maker.cl_id == 1 && ev[1].px == 10'100 && ev[1].qty == 10);
    CHECK(ev[2].maker.cl_id == 2 && ev[2].qty == 5 && ev[2].maker.leaves == 5);
    // B keeps its place (partially filled), C is still behind it.
    const auto q = b.queue_at(Side::Sell, 10'100);
    CHECK(q.size() == 2 && q[0].cl_id == 2 && q[0].leaves == 5 && q[1].cl_id == 3);
}

void test_partial_fill_keeps_queue_position() {
    OrderBook b;
    b.add(kA, 1, Side::Buy, 10'000, 10);
    b.add(kB, 2, Side::Buy, 10'000, 10);
    std::vector<BookEvent> ev;
    b.match(Side::Sell, std::nullopt, 4, 9, ev);
    CHECK(ev.size() == 1 && ev[0].maker.cl_id == 1 && ev[0].maker.leaves == 6);
    ev.clear();
    b.match(Side::Sell, std::nullopt, 8, 9, ev);  // A's remaining 6 first, then 2 of B
    CHECK(ev.size() == 2 && ev[0].maker.cl_id == 1 && ev[0].qty == 6 && ev[1].maker.cl_id == 2 && ev[1].qty == 2);
    CHECK(b.depth_at(Side::Buy, 10'000) == 8 && b.orders() == 1);
}

void test_market_sweeps_levels() {
    OrderBook b;
    b.add(kA, 1, Side::Sell, 10'000, 10);
    b.add(kA, 2, Side::Sell, 10'005, 10);
    b.add(kA, 3, Side::Sell, 10'010, 10);
    std::vector<BookEvent> ev;
    CHECK(b.match(Side::Buy, std::nullopt, 25, kB, ev) == 25);
    CHECK(ev.size() == 3 && ev[0].px == 10'000 && ev[1].px == 10'005 && ev[2].px == 10'010 && ev[2].qty == 5);
    CHECK(b.levels(Side::Sell) == 1 && *b.best_ask() == 10'010 && b.depth_at(Side::Sell, 10'010) == 5);
}

void test_limit_stops_at_its_price() {
    OrderBook b;
    b.add(kA, 1, Side::Sell, 10'000, 10);
    b.add(kA, 2, Side::Sell, 10'005, 10);
    b.add(kA, 3, Side::Sell, 10'010, 10);
    std::vector<BookEvent> ev;
    CHECK(b.match(Side::Buy, Price{10'005}, 100, kB, ev) == 20);  // 10'010 is beyond the limit
    CHECK(*b.best_ask() == 10'010);
    ev.clear();
    CHECK(b.match(Side::Sell, Price{1}, 5, kB, ev) == 0);  // no bids at all
}

void test_insufficient_liquidity() {
    OrderBook b;
    b.add(kA, 1, Side::Buy, 10'000, 30);
    std::vector<BookEvent> ev;
    CHECK(b.match(Side::Sell, std::nullopt, 100, kB, ev) == 30);  // the caller handles the other 70
    CHECK(b.orders() == 0 && !b.best_bid() && b.levels(Side::Buy) == 0);
}

void test_cancel_and_stale_ids() {
    OrderBook b;
    const ExchOrderId a = b.add(kA, 1, Side::Buy, 10'000, 10);
    const ExchOrderId x = b.add(kB, 2, Side::Buy, 10'000, 20);
    const ExchOrderId c = b.add(kC, 3, Side::Buy, 10'000, 30);
    BookOrder removed;
    CHECK(b.cancel(x, &removed) && removed.cl_id == 2 && removed.leaves == 20);
    CHECK(b.depth_at(Side::Buy, 10'000) == 40);
    const auto q = b.queue_at(Side::Buy, 10'000);
    CHECK(q.size() == 2 && q[0].cl_id == 1 && q[1].cl_id == 3);  // FIFO intact around the hole
    CHECK(!b.cancel(x));                                          // twice: no
    // The freed slot is reused by the next order; the old id must not reach it.
    const ExchOrderId y = b.add(kA, 4, Side::Sell, 10'050, 5);
    CHECK((y & 0xFFFF'FFFFu) == (x & 0xFFFF'FFFFu) && y != x);   // same slot, new generation
    CHECK(!b.cancel(x) && b.find(x) == nullptr);
    CHECK(b.find(y) != nullptr && b.find(y)->cl_id == 4);
    // Cancelling the last order at a price removes the level.
    CHECK(b.cancel(a) && b.cancel(c));
    CHECK(b.levels(Side::Buy) == 0 && !b.best_bid());
    CHECK(b.cancel(y) && b.orders() == 0);
}

void test_cancel_after_full_fill_fails() {
    OrderBook b;
    const ExchOrderId a = b.add(kA, 1, Side::Sell, 10'000, 10);
    std::vector<BookEvent> ev;
    b.match(Side::Buy, std::nullopt, 10, kB, ev);
    CHECK(!b.cancel(a));  // nothing left to cancel
}

void test_self_trade_prevention() {
    OrderBook b;
    b.add(kA, 1, Side::Sell, 10'000, 10);  // A's own order, first in the queue
    b.add(kB, 2, Side::Sell, 10'000, 10);
    std::vector<BookEvent> ev;
    CHECK(b.match(Side::Buy, std::nullopt, 15, kA, ev) == 10);  // A buys: never trades with itself
    CHECK(ev.size() == 2);
    CHECK(ev[0].kind == BookEvent::Kind::SelfTradeCancel && ev[0].maker.cl_id == 1 && ev[0].qty == 10);
    CHECK(ev[1].kind == BookEvent::Kind::Trade && ev[1].maker.cl_id == 2 && ev[1].qty == 10);
    CHECK(b.orders() == 0);
}

void test_fillable() {
    OrderBook b;
    b.add(kA, 1, Side::Sell, 10'000, 10);
    b.add(kB, 2, Side::Sell, 10'000, 10);
    b.add(kB, 3, Side::Sell, 10'010, 10);
    CHECK(b.fillable(Side::Buy, std::nullopt, 100, kC) == 30);
    CHECK(b.fillable(Side::Buy, Price{10'000}, 100, kC) == 20);  // limit stops it
    CHECK(b.fillable(Side::Buy, std::nullopt, 100, kA) == 20);   // own order excluded
    CHECK(b.fillable(Side::Buy, std::nullopt, 15, kC) == 15);    // capped at what was asked
    CHECK(b.fillable(Side::Sell, std::nullopt, 15, kC) == 0);    // no bids
    CHECK(b.orders() == 3);                                       // read-only
}

void test_grows_past_capacity() {
    OrderBook b(2);
    for (OrderId i = 1; i <= 50; ++i) b.add(kA, i, Side::Buy, 10'000 - static_cast<Price>(i) * 5, 1);
    CHECK(b.orders() == 50 && b.levels(Side::Buy) == 50 && *b.best_bid() == 9'995);
}

// Random adds, cancels and matches, checked step by step against a naive reference model
// (a list of orders kept in arrival order). Exercises every pointer/index path.
void test_matches_reference_model() {
    struct Ref {
        ExchOrderId id;
        OrderId     cl;
        Side        side;
        Price       px;
        Qty         leaves;
    };
    OrderBook b(16);
    std::vector<Ref> ref;
    SplitMix64 rng{42};
    OrderId next_cl = 1;
    for (int step = 0; step < 20'000; ++step) {
        const std::int64_t op = rng.in(0, 9);
        if (op < 5) {  // add a non-crossing order
            const Side side = rng.in(0, 1) ? Side::Buy : Side::Sell;
            Price px = side == Side::Buy ? rng.in(9'900, 10'000) : rng.in(10'005, 10'105);
            px -= px % 5;
            if (side == Side::Sell && px < 10'005) px = 10'005;
            const Qty q = rng.in(1, 50);
            ref.push_back(Ref{b.add(kA, next_cl, side, px, q), next_cl, side, px, q});
            ++next_cl;
        } else if (op < 8 && !ref.empty()) {  // cancel a random live order
            const std::size_t i = static_cast<std::size_t>(rng.in(0, static_cast<std::int64_t>(ref.size()) - 1));
            CHECK(b.cancel(ref[i].id));
            ref.erase(ref.begin() + static_cast<std::ptrdiff_t>(i));
        } else {  // aggressive order from another session
            const Side side = rng.in(0, 1) ? Side::Buy : Side::Sell;
            Qty q = rng.in(1, 120);
            std::vector<BookEvent> ev;
            const Qty traded = b.match(side, std::nullopt, q, kB, ev);
            // Reference: best price first, then arrival order.
            Qty want = 0;
            while (q > 0) {
                auto best = ref.end();
                for (auto it = ref.begin(); it != ref.end(); ++it) {
                    if (it->side == side) continue;
                    if (best == ref.end() || (side == Side::Buy ? it->px < best->px : it->px > best->px)) best = it;
                }
                if (best == ref.end()) break;
                const Qty f = std::min(q, best->leaves);
                q -= f;
                want += f;
                best->leaves -= f;
                if (best->leaves == 0) ref.erase(best);
            }
            CHECK(traded == want);
        }
        // Invariants after every step.
        if (step % 97 == 0) {
            std::map<std::pair<int, Price>, Qty> depth;
            for (const Ref& r : ref) depth[{static_cast<int>(r.side), r.px}] += r.leaves;
            for (const auto& [k, q] : depth) CHECK(b.depth_at(static_cast<Side>(k.first), k.second) == q);
            CHECK(b.orders() == ref.size());
        }
    }
}

}  // namespace

int main() {
    test_empty_book();
    test_best_prices_and_depth();
    test_price_then_time_priority();
    test_partial_fill_keeps_queue_position();
    test_market_sweeps_levels();
    test_limit_stops_at_its_price();
    test_insufficient_liquidity();
    test_cancel_and_stale_ids();
    test_cancel_after_full_fill_fails();
    test_self_trade_prevention();
    test_fillable();
    test_grows_past_capacity();
    test_matches_reference_model();
    return check_summary("order_book");
}
