#pragma once

// A price-time priority limit order book: the data structure only. No sessions, reports,
// validation or I/O (those are MatchingEngine's job), so it can be tested and benchmarked
// on its own.
//
// Layout
//
//   bids_  std::pmr::map<Price, Level, greater>   best (highest) bid = begin()
//   asks_  std::pmr::map<Price, Level, less>      best (lowest) ask  = begin()
//   Level  { total qty, order count, head, tail }  a FIFO: an intrusive doubly linked
//                                                  list threaded through slots_
//   slots_ std::vector<Slot>                       every resting order, reused via free_
//
// An order id is a *generational index*: (generation << 32) | (slot + 1). Looking an order up
// is an array index plus a generation compare, with no hashing. A stale id (its slot was freed and
// reused) fails the generation check instead of touching someone else's order.
//
// Complexity (L = price levels on a side, k = orders filled or skipped)
//
//   best price                 O(1)        map::begin() is cached by the tree
//   add resting order          O(log L)    find/insert the level, append to its FIFO
//   cancel by id               O(1)        unlink from the FIFO; + O(log L) if the level empties
//   reduce by id               O(1)        leaves and level total only; keeps queue position
//   match (sweep)              O(k + levels consumed), each emptied level erased in O(1) amortised
//   fillable (FOK pre-check)   O(levels inspected + own orders skipped)
//
// Iterator and pointer validity
//
//   std::map never moves its nodes: a pointer to a Level stays valid until that level is
//   erased, so each slot stores Level* and cancel needs no tree search. Erasing one level
//   invalidates only iterators to that level. slots_ is a vector: slot *indices* are stable, but
//   references into it are invalidated if it grows, so the code holds indices, never references,
//   across a call that can add an order. Growth beyond the reserved capacity is allowed
//   (amortised) but allocates; MatchingEngine reserves enough for the steady state.
//
// Memory: map nodes come from the std::pmr::memory_resource passed in. MatchingEngine passes a
// pool over a preallocated arena, so creating and erasing levels does not call operator new.

#include "types.h"

#include <cstdint>
#include <functional>
#include <map>
#include <memory_resource>
#include <optional>
#include <utility>
#include <vector>

namespace oms {

using BookId = std::uint64_t;  // the book's internal handle (generational slot index), 0 = none; not the exchange order id clients see
using SessionId   = std::uint32_t;
constexpr SessionId kSyntheticSession = 0;  // owner of the simulator's synthetic liquidity

// What the book knows about one resting order.
struct BookOrder {
    BookId   id       = 0;
    SessionId     session  = 0;
    std::uint32_t owner_ref = 0;  // opaque to the book: the owner's index for its own record (fits in padding)
    OrderId       cl_id    = 0;   // the owner's id for it
    Side          side     = Side::Buy;
    Price         px       = 0;
    Qty           qty      = 0;   // quantity when it started resting
    Qty           leaves   = 0;   // still resting
    std::uint64_t seq      = 0;   // arrival order: lower = earlier = higher priority at its price
};

static_assert(sizeof(BookOrder) == 64, "owner_ref must stay in BookOrder's padding");

// One thing that happened to a resting (maker) order during a match.
struct BookEvent {
    enum class Kind : std::uint8_t { Trade, SelfTradeCancel };
    Kind      kind  = Kind::Trade;
    BookOrder maker;              // the maker as it is *after* the event (leaves updated)
    Price     px    = 0;          // trade price: always the maker's (resting) price
    Qty       qty   = 0;          // Trade: shares traded. SelfTradeCancel: shares cancelled
};

class OrderBook {
public:
    // `capacity`: resting orders preallocated. `mr`: memory for the price-level maps.
    explicit OrderBook(std::size_t capacity = 1'024, std::pmr::memory_resource* mr = std::pmr::get_default_resource());

    OrderBook(const OrderBook&) = delete;             // slots point into the maps
    OrderBook& operator=(const OrderBook&) = delete;

    // Takes liquidity from the side opposite `taker_side`, best price first, FIFO within a
    // price, until `qty` is done or the next price no longer crosses `limit` (no limit for a
    // market order). Trades happen at the maker's price. A resting order of the taker's own
    // session (other than the synthetic one) is cancelled instead of traded (self-trade
    // prevention, "cancel resting"). Events are appended to `out`. Returns shares traded.
    Qty match(Side taker_side, std::optional<Price> limit, Qty qty, SessionId taker_session, std::vector<BookEvent>& out);

    // How much `match` could trade right now, counting at most `up_to` (FOK pre-check).
    // Excludes the taker's own orders, which match would cancel rather than trade.
    Qty fillable(Side taker_side, std::optional<Price> limit, Qty up_to, SessionId taker_session) const;

    // Rests an order at the back of its price's queue. The caller must have matched it
    // first: a resting order must not cross the other side.
    BookId add(SessionId session, OrderId cl_id, Side side, Price px, Qty qty, std::uint32_t owner_ref = 0);

    // Removes a resting order. False if the id is unknown or no longer resting.
    bool cancel(BookId id, BookOrder* removed = nullptr);

    // Lowers a resting order's leaves in place, keeping its time priority (a quantity
    // decrease at the same price does not lose its place in the queue). False if the id is
    // not resting or new_leaves is not in [1, current leaves). O(1).
    bool reduce(BookId id, Qty new_leaves);

    const BookOrder* find(BookId id) const;

    std::optional<Price> best_bid() const;
    std::optional<Price> best_ask() const;
    Qty depth_at(Side side, Price px) const;     // total resting at one price
    std::size_t levels(Side side) const { return side == Side::Buy ? bids_.size() : asks_.size(); }
    std::size_t orders() const { return live_; }

    // Calls f(const BookOrder&) for every resting order, in no particular order.
    // f must not modify the book; collect ids and cancel afterwards.
    template <typename F>
    void for_each_order(F&& f) const {
        for (const Slot& s : slots_) {
            if (s.live) f(s.o);
        }
    }

    // FIFO of one price level, front first (tests and diagnostics; allocates).
    std::vector<BookOrder> queue_at(Side side, Price px) const;

private:
    static constexpr std::uint32_t kNil = 0xFFFF'FFFFu;

    struct Level {
        Qty           total = 0;
        std::uint32_t count = 0;
        std::uint32_t head  = kNil;
        std::uint32_t tail  = kNil;
    };
    struct Slot {
        BookOrder     o;
        Level*        level = nullptr;  // the level it rests in (map nodes never move)
        std::uint32_t prev  = kNil;
        std::uint32_t next  = kNil;
        std::uint32_t gen   = 0;        // bumped every time the slot is freed
        bool          live  = false;
    };
    using BidLevels = std::pmr::map<Price, Level, std::greater<Price>>;
    using AskLevels = std::pmr::map<Price, Level, std::less<Price>>;

    template <typename Levels>
    Qty match_levels(Levels& levels, Side maker_side, std::optional<Price> limit, Qty qty, SessionId taker,
                     std::vector<BookEvent>& out);
    template <typename Levels>
    Qty fillable_levels(const Levels& levels, std::optional<Price> limit, Qty up_to, SessionId taker) const;
    template <typename Levels>
    BookId add_to(Levels& levels, SessionId session, OrderId cl_id, Side side, Price px, Qty qty, std::uint32_t ref);

    // Does a maker at `px` on `maker_side` trade against a taker with this limit?
    static bool crosses(Side maker_side, Price px, std::optional<Price> limit) {
        if (!limit) return true;
        return maker_side == Side::Sell ? px <= *limit : px >= *limit;
    }
    std::uint32_t slot_of(BookId id) const;  // kNil if the id is not live
    std::uint32_t alloc_slot();
    void unlink(std::uint32_t si);   // from its level's FIFO (does not erase the level)
    void free_slot(std::uint32_t si);
    void erase_level_if_empty(Side side, Price px);

    BidLevels                  bids_;
    AskLevels                  asks_;
    std::vector<Slot>          slots_;
    std::vector<std::uint32_t> free_;
    std::size_t                live_ = 0;
    std::uint64_t              next_seq_ = 1;
};

}  // namespace oms
