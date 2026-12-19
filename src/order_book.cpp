#include "order_book.h"
#include "prefault.h"

#include <algorithm>

namespace oms {

OrderBook::OrderBook(std::size_t capacity, std::pmr::memory_resource* mr) : bids_(mr), asks_(mr) {
    // Allocated and pre-faulted (prefault.h), so the first order into a fresh 4 KiB page does
    // not take a page fault on the hot path.
    prefault(slots_, capacity);
    prefault(free_, capacity);
}

// ---------------------------------------------------------------- ids and slots

std::uint32_t OrderBook::slot_of(BookId id) const {
    const std::uint64_t index_plus_one = id & 0xFFFF'FFFFu;
    if (index_plus_one == 0 || index_plus_one > slots_.size()) return kNil;
    const auto si = static_cast<std::uint32_t>(index_plus_one - 1);
    const Slot& s = slots_[si];
    return s.live && s.gen == static_cast<std::uint32_t>(id >> 32) ? si : kNil;
}

std::uint32_t OrderBook::alloc_slot() {
    if (!free_.empty()) {
        const std::uint32_t si = free_.back();
        free_.pop_back();
        return si;
    }
    slots_.emplace_back();  // beyond the reserved capacity this allocates (amortised)
    return static_cast<std::uint32_t>(slots_.size() - 1);
}

void OrderBook::free_slot(std::uint32_t si) {
    Slot& s = slots_[si];
    s.live = false;
    s.level = nullptr;
    ++s.gen;  // every id that pointed here is now stale
    free_.push_back(si);
    --live_;
}

void OrderBook::unlink(std::uint32_t si) {
    Slot& s = slots_[si];
    Level& L = *s.level;
    if (s.prev != kNil) slots_[s.prev].next = s.next; else L.head = s.next;
    if (s.next != kNil) slots_[s.next].prev = s.prev; else L.tail = s.prev;
    L.total -= s.o.leaves;
    --L.count;
    s.prev = s.next = kNil;
}

void OrderBook::erase_level_if_empty(Side side, Price px) {
    if (side == Side::Buy) {
        const auto it = bids_.find(px);
        if (it != bids_.end() && it->second.head == kNil) bids_.erase(it);
    } else {
        const auto it = asks_.find(px);
        if (it != asks_.end() && it->second.head == kNil) asks_.erase(it);
    }
}

// ---------------------------------------------------------------- resting orders

template <typename Levels>
BookId OrderBook::add_to(Levels& levels, SessionId session, OrderId cl_id, Side side, Price px, Qty qty,
                         std::uint32_t ref) {
    Level& L = levels.try_emplace(px).first->second;  // existing level, or a new empty one
    const std::uint32_t si = alloc_slot();
    Slot& s = slots_[si];
    const BookId id = (static_cast<std::uint64_t>(s.gen) << 32) | (static_cast<std::uint64_t>(si) + 1);
    s.o = BookOrder{id, session, ref, cl_id, side, px, qty, qty, next_seq_++};
    s.level = &L;
    s.live = true;
    // Append at the tail: later arrivals queue behind earlier ones at the same price.
    s.prev = L.tail;
    s.next = kNil;
    if (L.tail != kNil) slots_[L.tail].next = si; else L.head = si;
    L.tail = si;
    L.total += qty;
    ++L.count;
    ++live_;
    return id;
}

BookId OrderBook::add(SessionId session, OrderId cl_id, Side side, Price px, Qty qty, std::uint32_t owner_ref) {
    return side == Side::Buy ? add_to(bids_, session, cl_id, side, px, qty, owner_ref)
                             : add_to(asks_, session, cl_id, side, px, qty, owner_ref);
}

bool OrderBook::reduce(BookId id, Qty new_leaves) {
    const std::uint32_t si = slot_of(id);
    if (si == kNil) return false;
    Slot& sl = slots_[si];
    if (new_leaves <= 0 || new_leaves >= sl.o.leaves) return false;
    const Qty cut = sl.o.leaves - new_leaves;
    sl.o.leaves = new_leaves;
    sl.o.qty -= cut;
    sl.level->total -= cut;
    return true;
}

bool OrderBook::cancel(BookId id, BookOrder* removed) {
    const std::uint32_t si = slot_of(id);
    if (si == kNil) return false;
    const BookOrder o = slots_[si].o;
    unlink(si);
    free_slot(si);
    erase_level_if_empty(o.side, o.px);
    if (removed) *removed = o;
    return true;
}

const BookOrder* OrderBook::find(BookId id) const {
    const std::uint32_t si = slot_of(id);
    return si == kNil ? nullptr : &slots_[si].o;
}

// ---------------------------------------------------------------- matching

template <typename Levels>
Qty OrderBook::match_levels(Levels& levels, Side maker_side, std::optional<Price> limit, Qty qty, SessionId taker,
                            std::vector<BookEvent>& out) {
    Qty traded = 0;
    while (qty > 0 && !levels.empty()) {
        const auto it = levels.begin();  // best price on the maker side
        const Price px = it->first;
        if (!crosses(maker_side, px, limit)) break;
        Level& L = it->second;

        while (qty > 0 && L.head != kNil) {
            const std::uint32_t si = L.head;  // oldest order at this price goes first
            Slot& s = slots_[si];
            if (taker != kSyntheticSession && s.o.session == taker) {
                // Self-trade prevention: never trade with yourself; cancel the resting order.
                BookEvent e{BookEvent::Kind::SelfTradeCancel, s.o, px, s.o.leaves};
                unlink(si);
                e.maker.leaves = 0;
                free_slot(si);
                out.push_back(e);
                continue;
            }
            const Qty q = std::min(qty, s.o.leaves);
            s.o.leaves -= q;
            L.total -= q;
            qty -= q;
            traded += q;
            out.push_back(BookEvent{BookEvent::Kind::Trade, s.o, px, q});
            if (s.o.leaves == 0) {
                unlink(si);  // leaves is already 0, so the level total is unaffected
                free_slot(si);
            }
        }
        if (L.head == kNil) levels.erase(it);  // the level is used up
    }
    return traded;
}

Qty OrderBook::match(Side taker_side, std::optional<Price> limit, Qty qty, SessionId taker_session,
                     std::vector<BookEvent>& out) {
    if (qty <= 0) return 0;
    return taker_side == Side::Buy ? match_levels(asks_, Side::Sell, limit, qty, taker_session, out)
                                   : match_levels(bids_, Side::Buy, limit, qty, taker_session, out);
}

template <typename Levels>
Qty OrderBook::fillable_levels(const Levels& levels, std::optional<Price> limit, Qty up_to, SessionId taker) const {
    Qty avail = 0;
    for (const auto& [px, L] : levels) {
        if (avail >= up_to) break;
        const Side maker_side = L.head != kNil ? slots_[L.head].o.side : Side::Buy;
        if (!crosses(maker_side, px, limit)) break;
        if (taker == kSyntheticSession) {
            avail += L.total;
            continue;
        }
        for (std::uint32_t si = L.head; si != kNil && avail < up_to; si = slots_[si].next) {
            if (slots_[si].o.session != taker) avail += slots_[si].o.leaves;
        }
    }
    return std::min(avail, up_to);
}

Qty OrderBook::fillable(Side taker_side, std::optional<Price> limit, Qty up_to, SessionId taker_session) const {
    return taker_side == Side::Buy ? fillable_levels(asks_, limit, up_to, taker_session)
                                   : fillable_levels(bids_, limit, up_to, taker_session);
}

// ---------------------------------------------------------------- queries

std::optional<Price> OrderBook::best_bid() const {
    if (bids_.empty()) return std::nullopt;
    return bids_.begin()->first;
}

std::optional<Price> OrderBook::best_ask() const {
    if (asks_.empty()) return std::nullopt;
    return asks_.begin()->first;
}

Qty OrderBook::depth_at(Side side, Price px) const {
    if (side == Side::Buy) {
        const auto it = bids_.find(px);
        return it == bids_.end() ? 0 : it->second.total;
    }
    const auto it = asks_.find(px);
    return it == asks_.end() ? 0 : it->second.total;
}

std::vector<BookOrder> OrderBook::queue_at(Side side, Price px) const {
    std::vector<BookOrder> out;
    const Level* L = nullptr;
    if (side == Side::Buy) {
        const auto it = bids_.find(px);
        if (it != bids_.end()) L = &it->second;
    } else {
        const auto it = asks_.find(px);
        if (it != asks_.end()) L = &it->second;
    }
    if (!L) return out;
    for (std::uint32_t si = L->head; si != kNil; si = slots_[si].next) out.push_back(slots_[si].o);
    return out;
}

}  // namespace oms
