#pragma once

// Box 3: pre-trade risk (upgrade Phase 4: docs/architecture.md §15).
//
// One RiskEngine is one account. Every new order and every replace goes through
// check_and_reserve*(), which runs every limit and, if all pass, records the order's worst-case
// exposure as a reservation *in the same call*: check and reserve cannot be separated, so two
// intents can never both pass against the same headroom. After every exchange report the owner
// calls sync() with the OMS's view of the order; the reservation then follows the OMS's rules
// (oms.h): leaves are held while an order lives, kept through PENDING_CANCEL and UNCERTAIN, the
// larger of old and new terms during PENDING_REPLACE, reduced by fills, and released only when
// the order is terminal (FILLED, or CANCELLED / REJECTED confirmed by the exchange). sync() works
// from deltas against what it last saw, so a duplicate report (which the OMS ignores) changes
// nothing here either.
//
// Threads: a RiskEngine has one owner thread, like the rest of this code. Several pipelines in
// one thread may share an engine (one account, several strategies). Callers on several threads
// use ConcurrentRiskEngine, which runs every operation under one mutex; see the end of this file
// for why atomics alone cannot do this.
//
// Hot path: no allocation (reserve() first), no I/O. The kill-switch state file is written only
// when the switch trips or is reset.

#include "types.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <string>
#include <vector>

namespace oms {

using ParentId      = std::uint32_t;  // 0 = the order belongs to no parent order
using ReservationId = std::uint32_t;  // 0 = none (the check failed)

constexpr std::int64_t kNoLimit = std::numeric_limits<std::int64_t>::max();
constexpr ParentId     kInvalidParent = std::numeric_limits<ParentId>::max();  // registration was refused

struct RiskLimits {
    Qty   max_order_qty      = 1'000;                          // child order (fat finger)
    Price max_order_notional = 20'00'000 * kPaisePerRupee;     // Rs 20 lakh per order
    Qty   max_parent_qty     = 1'000'000;                      // a parent order may not be larger
    Qty   max_long_qty       = 5'000;                          // position + every working buy filling
    Qty   max_short_qty      = 5'000;                          // -(position - every working sell filling)
    Price max_gross_notional = 10'00'00'000 * kPaisePerRupee;  // Rs 10 crore: |position| x mark + working orders
    std::int64_t max_open_orders       = 64;                   // live orders, including pending and uncertain
    std::int64_t max_orders_per_window = 100;                  // new orders + replaces approved within...
    std::int64_t rate_window_ns        = 1'000'000'000;        // ...this much time (kNoLimit count = off)
    std::int64_t collar_bps            = 500;                  // order price within +-5% of the last trade
    std::int64_t max_md_age_ns         = 5'000'000'000;        // market data older than this is stale
    Price max_loss     = 50'000 * kPaisePerRupee;              // kill switch when total P&L <= -max_loss
    Price max_drawdown = kNoLimit;                             // kill switch when P&L falls this far from its peak

    // Throws std::invalid_argument if a limit is negative or the rate window is unusable.
    void validate() const;
};

// Why an order was refused (or Pass). Structured, stable codes: the decision log and the
// counters use them, and to_string() gives the name used in output.
enum class RiskResult : std::uint8_t {
    Pass,
    InvalidOrder,        // qty <= 0, limit order without a positive price, bad replace terms
    NoMarket,            // no valid market data yet (or no last trade to price against)
    CrossedMarket,       // bid >= ask: the market data cannot be right
    StaleMarketData,     // the feed marked its data unreliable, or the last tick is too old
    OrderQtyTooLarge,
    NotionalTooLarge,
    PriceCollar,         // the order would trade too far from the last trade
    ParentUnknown,       // the parent id was never registered (or its registration was refused)
    ParentSideMismatch,
    ParentQtyTooLarge,   // register_parent: larger than max_parent_qty
    ParentQtyExceeded,   // filled + working + this child would exceed the parent
    LongLimit,
    ShortLimit,
    GrossExposure,
    OpenOrderLimit,
    RateLimit,
    KillSwitch,
    Overflow,            // an exposure did not fit in 64 bits: refused, never wrapped
    Count_               // number of values, keep last
};
const char* to_string(RiskResult r);

enum class KillReason : std::uint8_t { None, LossLimit, Drawdown, Manual, StateFile, StateFileUnreadable };
const char* to_string(KillReason r);

enum class RiskEvent : std::uint8_t { NewOrder, Replace, RegisterParent, Adopt, KillSwitchTrip, KillSwitchReset };
const char* to_string(RiskEvent e);

// One audited decision. 64 bytes, trivially copyable: written into a preallocated ring on the
// hot path, formatted only when the log is written out.
struct RiskDecisionRecord {
    std::uint64_t seq         = 0;  // 1, 2, 3, ... per engine
    TimestampNs   now         = 0;
    std::int64_t  value       = 0;  // what was measured against the limit that decided (0 on Pass)
    std::int64_t  limit       = 0;  // that limit
    Qty           qty         = 0;
    Price         px          = 0;  // price the order was valued at
    ParentId      parent      = 0;
    ReservationId reservation = 0;  // 0 if refused
    RiskEvent     event       = RiskEvent::NewOrder;
    RiskResult    result      = RiskResult::Pass;
    Side          side        = Side::Buy;
    OrderType     type        = OrderType::Market;
    KillReason    kill        = KillReason::None;  // trip / reset events
    std::uint8_t  pad_[3]     = {};
};
static_assert(sizeof(RiskDecisionRecord) == 64, "one cache line per record");

// The last `capacity` decisions, oldest first. Overwrites when full and counts what it dropped,
// so a long run neither allocates nor stops recording.
class RiskDecisionLog {
public:
    explicit RiskDecisionLog(std::size_t capacity = 1'024);
    void add(const RiskDecisionRecord& r);
    std::size_t   size() const { return total_ < ring_.size() ? static_cast<std::size_t>(total_) : ring_.size(); }
    std::uint64_t total() const { return total_; }
    std::uint64_t dropped() const { return total_ - size(); }
    const RiskDecisionRecord& at(std::size_t i) const;  // 0 = oldest kept
    // CSV with a `label` column (e.g. date and algo). append = add rows to an existing file
    // (the header is written only to an empty file). Returns false on an I/O error.
    bool write_csv(const std::string& path, const std::string& label, bool append) const;
    void clear() { total_ = 0; }

private:
    std::vector<RiskDecisionRecord> ring_;
    std::uint64_t total_ = 0;
};

struct RiskDecision {
    RiskResult    result = RiskResult::Pass;
    ReservationId id     = 0;  // the reservation to pass to sync(); 0 unless Pass
};

// Account exposure right now. worst_long / worst_short assume every working buy / sell fills.
struct RiskExposure {
    Qty   position           = 0;
    Qty   reserved_buy_qty   = 0;
    Qty   reserved_sell_qty  = 0;
    Price reserved_buy_notional  = 0;
    Price reserved_sell_notional = 0;
    Price buy_notional       = 0;  // filled
    Price sell_notional      = 0;
    std::int64_t open_orders = 0;
    Qty   worst_long() const { return position + reserved_buy_qty; }
    Qty   worst_short() const { return reserved_sell_qty - position; }
    // Total P&L marked at `mark`: sells - buys + position x mark. Linear in the fills, so it does
    // not depend on the cost-basis convention and adds up across strategies sharing the account.
    Price total_pnl(Price mark) const { return sell_notional - buy_notional + position * mark; }
};

class RiskEngine {
public:
    explicit RiskEngine(RiskLimits limits, std::size_t log_capacity = 1'024);

    // Space for this many reservations, so the hot path does not allocate. Call before trading.
    void reserve(std::size_t orders);

    // A parent order (e.g. a TWAP of 5,000 shares). Returns its id, or 0 with *why set if it is
    // refused (qty <= 0: InvalidOrder; larger than max_parent_qty: ParentQtyTooLarge).
    ParentId register_parent(Side side, Qty qty, TimestampNs now, RiskResult* why = nullptr);

    // A new order: every limit, then (on Pass) the reservation, in one call. `md_stale` = the
    // feed cannot vouch for its data. `now` is on the market clock (tick time) so replay is
    // deterministic. The returned id goes with the order to sync().
    RiskDecision check_and_reserve(const OrderIntent& intent, ParentId parent, const MarketState& m,
                                   bool md_stale, TimestampNs now);

    // A replace of live order `o` (reservation `id`) to new total `new_qty` at `new_px`. Checks the
    // new terms; on Pass reserves max(old, new) leaves at max(old, new) price at once, as the OMS
    // will while the replace is pending. A replace that adds no risk (same or fewer leaves, same or
    // better price) passes even with the kill switch tripped or the data stale.
    RiskResult check_and_reserve_replace(ReservationId id, const Order& o, Qty new_qty, Price new_px,
                                         const MarketState& m, bool md_stale, TimestampNs now);

    // The OMS's current view of the order behind reservation `id`: applies new fills to the
    // position, sets the reservation to o.reserved, releases it when o is terminal. Idempotent.
    void sync(ReservationId id, const Order& o);

    // An order that already exists (journal restore): takes its fills and reservation as they are,
    // without checking limits. Returns its reservation id.
    ReservationId adopt(const Order& o, ParentId parent, TimestampNs now);

    // Kill switch. Trips on its own when the loss or drawdown limit is breached (checked on every
    // new order or risk-increasing replace) and then refuses every new order until reset
    // explicitly. trip() is the manual halt. reset() needs a non-empty reason; it is not an
    // override: if the loss limit is still breached, the next check trips it again.
    void trip_kill_switch(KillReason why, TimestampNs now);
    void trip_kill_switch() { trip_kill_switch(KillReason::Manual, 0); }
    bool reset_kill_switch(const std::string& reason, TimestampNs now);
    bool killed() const { return killed_; }
    KillReason kill_reason() const { return kill_reason_; }
    std::uint64_t state_write_errors() const { return state_write_errors_; }  // trips / resets not persisted

    // Persistence: the kill switch is stored in `path` and survives a restart. Reads it now: a
    // tripped state is restored; a file that cannot be parsed counts as tripped (fail closed);
    // a missing file is a clean start. Every trip and reset rewrites it atomically (temp file,
    // fsync, rename). Returns false with *err if the file exists but is unreadable.
    bool attach_state_file(const std::string& path, std::string* err = nullptr);

    const RiskLimits&      limits() const { return limits_; }
    const RiskExposure&    exposure() const { return x_; }
    const RiskDecisionLog& log() const { return log_; }
    std::uint64_t count(RiskResult r) const { return counts_[static_cast<std::size_t>(r)]; }
    std::size_t   reservations() const { return res_.size(); }
    Qty parent_filled(ParentId p) const;
    Qty parent_reserved(ParentId p) const;
    // Highest worst-case long / short / gross ever held (tests: never above the limits).
    Qty   peak_worst_long() const { return peak_long_; }
    Qty   peak_worst_short() const { return peak_short_; }
    Price peak_gross() const { return peak_gross_; }

    // Recomputes every aggregate from the reservations (tests; O(n)).
    bool check_invariants(std::string* why = nullptr) const;

    // The per-share price a reservation is valued at: the touch for a market order, the limit
    // (or the larger terms of a pending replace) for a limit order, and for a sell limit never
    // less than the touch (B3). Public so an account-level layer can value an order exactly as
    // this engine will before asking it (upgrade Phase 6).
    static Price reservation_px(Side side, OrderType type, Price limit_px, Price pending_px, Price touch);

private:
    struct Reservation {
        Qty       reserved     = 0;   // shares that may still fill
        Price     px           = 0;   // per-share price the notional reservation uses
        Price     touch_px     = 0;   // bid / ask when the order was approved
        Qty       cum_qty      = 0;   // fills already applied
        Price     cum_notional = 0;
        ParentId  parent       = 0;
        Side      side         = Side::Buy;
        OrderType type         = OrderType::Market;
        bool      live         = false;
    };
    struct Parent {
        Side side     = Side::Buy;
        Qty  qty      = 0;
        Qty  filled   = 0;
        Qty  reserved = 0;
    };
    // Outcome of the checks shared by new orders and replaces.
    struct Verdict {
        RiskResult   result = RiskResult::Pass;
        std::int64_t value  = 0;
        std::int64_t limit  = 0;
    };

    Verdict check_kill_switch(const MarketState& m, TimestampNs now);
    Verdict check_market(const MarketState& m, bool md_stale, TimestampNs now) const;
    Verdict check_price(Price px, const MarketState& m) const;
    Verdict check_exposure(Side side, ParentId parent, Qty add_qty, Price add_notional, bool new_order,
                           TimestampNs now) const;
    void set_reservation(Reservation& r, Qty qty, Price px);
    void apply_fills(Reservation& r, Qty cum_qty, Price cum_notional);
    void note_peaks();
    void note_rate(TimestampNs now);
    RiskResult decide(RiskEvent ev, const Verdict& v, const OrderIntent& what, ParentId parent, ReservationId id,
                      Price px, TimestampNs now);
    void log_kill(RiskEvent ev, KillReason why, TimestampNs now);
    bool save_state(TimestampNs now) const;

    RiskLimits   limits_;
    RiskExposure x_;
    std::vector<Reservation> res_;      // res_[id - 1]
    std::vector<Parent>      parents_;  // parents_[id - 1]
    std::vector<TimestampNs> rate_ring_;  // when the last max_orders_per_window submissions were approved
    std::size_t   rate_next_  = 0;
    std::uint64_t rate_count_ = 0;
    bool          killed_ = false;
    KillReason    kill_reason_ = KillReason::None;
    TimestampNs   kill_ts_ = 0;
    bool          have_peak_ = false;
    Price         peak_pnl_ = 0;
    Qty           peak_long_ = 0, peak_short_ = 0;
    Price         peak_gross_ = 0;
    Price         last_mark_ = 0;
    std::string   state_path_;
    std::uint64_t state_write_errors_ = 0;
    RiskDecisionLog log_;
    std::uint64_t   seq_ = 0;
    std::array<std::uint64_t, static_cast<std::size_t>(RiskResult::Count_)> counts_{};
};

// A RiskEngine shared by several threads. Every operation runs under one mutex, so the whole
// check-then-reserve is atomic with respect to every other operation on the account.
//
// Why not atomics: each limit alone could be an atomic counter updated with compare-and-swap, but
// an order must fit under *every* limit at once (long qty, gross notional, open orders, parent,
// rate). Two separate CAS operations leave a moment where one is reserved and the other is not:
// another thread then sees a half-made reservation (and is refused for headroom that is not really
// used), or the second CAS fails and the first must be undone after others have acted on it. What
// must be atomic is the decision over several variables together, and that needs one lock (or one
// thread that owns the account and serialises the requests). tests/test_risk.cpp shows the race.
class ConcurrentRiskEngine {
public:
    explicit ConcurrentRiskEngine(RiskLimits limits, std::size_t log_capacity = 1'024)
        : engine_(limits, log_capacity) {}

    RiskDecision check_and_reserve(const OrderIntent& intent, ParentId parent, const MarketState& m, bool md_stale,
                                   TimestampNs now) {
        std::lock_guard<std::mutex> g(mu_);
        return engine_.check_and_reserve(intent, parent, m, md_stale, now);
    }
    void sync(ReservationId id, const Order& o) {
        std::lock_guard<std::mutex> g(mu_);
        engine_.sync(id, o);
    }
    // Anything else, under the same lock: with_lock([](RiskEngine& e) { ... }).
    template <typename F>
    auto with_lock(F&& f) {
        std::lock_guard<std::mutex> g(mu_);
        return f(engine_);
    }

private:
    std::mutex mu_;
    RiskEngine engine_;
};

}  // namespace oms
