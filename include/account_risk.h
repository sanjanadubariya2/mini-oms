#pragma once

// Account-level pre-trade risk across instruments (upgrade Phase 6).
//
// Two layers, both owned by ONE thread (the risk thread in the sharded desk, the only thread
// in the single-threaded desk):
//
//   per (client, instrument) "pair": a full Phase 4 RiskEngine. It keeps every per-symbol
//     check (child size, notional, price collar, stale data, parent orders, long/short shares,
//     open orders) and every per-order reservation through the order lifecycle.
//
//   per client "account": aggregates its pairs. Limits on the account's gross, long and short
//     notional over all instruments, its open orders, its order rate and its loss (kill switch).
//
// check_and_reserve() is one logically atomic step: the account checks run first (they value
// the order exactly as the pair engine will, with RiskEngine::reservation_px), then the pair
// engine checks and reserves, then the account totals take the new reservation. Nothing else
// can run in between because nothing else touches this object: it has a single writer. That is
// what stops orders on DIFFERENT instruments, each fine on its own, from together breaking the
// account limit: they are decided one after another against the same running total.
//
// Marks. An account's exposure is the sum of its pairs' exposures, each valued at that pair's
// last mark: the last trade price seen in a risk event for that pair (a check, or the syncs that
// follow it). Pairs without recent risk events keep an older mark. The account limits are exact
// against those marks at the moment of each decision; a price move on an instrument with no
// risk event does not re-value the account until its next event (documented limitation).

#include "instrument.h"
#include "risk.h"
#include "types.h"

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace oms {

using ClientId = std::uint32_t;   // 1..number of accounts; 0 = none
using PairId   = std::uint32_t;   // 1..number of (client, instrument) pairs; 0 = none
constexpr ClientId kNoClient = 0;
constexpr PairId   kNoPair   = 0;

struct AccountLimits {
    Price        max_gross_notional    = 50'00'00'000 * kPaisePerRupee;  // Rs 50 crore over all instruments
    Price        max_long_notional     = kNoLimit;   // sum over instruments of (long position + working buys)
    Price        max_short_notional    = kNoLimit;
    std::int64_t max_open_orders       = 1'024;      // live orders over all instruments
    std::int64_t max_orders_per_window = kNoLimit;   // approvals within rate_window_ns, all instruments
    std::int64_t rate_window_ns        = 1'000'000'000;
    Price        max_loss              = kNoLimit;   // account kill switch: total P&L <= -max_loss
    void validate() const;  // throws std::invalid_argument
};

enum class AccountResult : std::uint8_t {
    Pass,
    UnknownPair,       // no such (client, instrument) pair: invalid client or instrument
    KillSwitch,        // the account's kill switch is on
    LossLimit,         // this decision tripped it
    GrossExposure,
    LongExposure,
    ShortExposure,
    OpenOrderLimit,
    RateLimit,
    Overflow,          // an aggregate did not fit in 64 bits: refused, never wrapped
    SymbolRefused,     // the account checks passed; the pair's RiskEngine refused (see `symbol`)
    Count_
};
const char* to_string(AccountResult r);

struct AccountDecision {
    AccountResult result = AccountResult::Pass;
    RiskResult    symbol = RiskResult::Pass;  // the pair engine's verdict (Pass unless SymbolRefused)
    ReservationId id     = 0;                 // the pair reservation, for sync(); 0 unless Pass
};

struct AccountExposure {
    Price        gross_notional = 0;   // sum over pairs of |position| x mark + reserved notional
    Price        long_notional  = 0;
    Price        short_notional = 0;
    Price        pnl            = 0;   // realised + unrealised at the pairs' marks
    std::int64_t open_orders    = 0;
};

struct AccountDecisionRecord {
    std::uint64_t seq        = 0;
    TimestampNs   now        = 0;
    std::int64_t  value      = 0;   // what was measured against the limit that decided (0 on Pass)
    std::int64_t  limit      = 0;
    Qty           qty        = 0;
    Price         px         = 0;   // per-share price the order was valued at
    ClientId      client     = 0;
    InstrumentId  instrument = 0;
    ReservationId reservation = 0;
    AccountResult result     = AccountResult::Pass;
    RiskResult    symbol     = RiskResult::Pass;
    Side          side       = Side::Buy;
    std::uint8_t  pad_       = 0;
};
static_assert(sizeof(AccountDecisionRecord) == 64, "one cache line per record");

class AccountRisk {
public:
    // symbol_limits: the limits every pair engine gets. pair_log_capacity: each pair engine's own
    // decision log (kept small: the account log below records every decision with the pair result).
    AccountRisk(const InstrumentMaster& master, RiskLimits symbol_limits, std::size_t log_capacity = 4'096,
                std::size_t pair_log_capacity = 16);

    ClientId add_account(std::string name, AccountLimits limits);
    std::size_t accounts() const { return accounts_.size(); }
    const std::string& name(ClientId c) const { return accounts_.at(c - 1).name; }

    // Set-up (allocates): the pair for (client, instrument), created on first use. kNoPair if the
    // client or the instrument is invalid.
    PairId pair(ClientId client, InstrumentId instrument);
    PairId find_pair(ClientId client, InstrumentId instrument) const;
    std::size_t pairs() const { return pairs_.size(); }
    ClientId client_of(PairId p) const { return pairs_.at(p - 1).client; }
    InstrumentId instrument_of(PairId p) const { return pairs_.at(p - 1).instrument; }

    ParentId register_parent(PairId p, Side side, Qty qty, TimestampNs now, RiskResult* why = nullptr);

    AccountDecision check_and_reserve(PairId p, ParentId parent, const OrderIntent& intent, const MarketState& m,
                                      bool md_stale, TimestampNs now);
    void sync(PairId p, ReservationId id, const Order& o);

    void trip_kill_switch(ClientId c, TimestampNs now);
    bool reset_kill_switch(ClientId c, const std::string& reason, TimestampNs now);  // false: empty reason / not killed
    bool killed(ClientId c) const { return accounts_.at(c - 1).killed; }

    const AccountExposure& exposure(ClientId c) const { return accounts_.at(c - 1).x; }
    const AccountLimits& limits(ClientId c) const { return accounts_.at(c - 1).limits; }
    Price peak_gross(ClientId c) const { return accounts_.at(c - 1).peak_gross; }   // right after approvals
    std::int64_t peak_open(ClientId c) const { return accounts_.at(c - 1).peak_open; }
    const RiskEngine& pair_risk(PairId p) const { return *pairs_.at(p - 1).engine; }
    Price pair_mark(PairId p) const { return pairs_.at(p - 1).mark; }

    std::uint64_t count(AccountResult r) const { return counts_[static_cast<std::size_t>(r)]; }
    std::uint64_t symbol_count(RiskResult r) const { return symbol_counts_[static_cast<std::size_t>(r)]; }
    std::uint64_t decisions() const { return seq_; }
    const std::vector<AccountDecisionRecord>& log() const { return log_; }  // ring; see log_total()
    std::uint64_t log_total() const { return seq_; }
    bool write_log_csv(const std::string& path) const;

    // Recomputes every account total from its pairs and compares (tests; O(pairs)).
    bool check_invariants(std::string* why = nullptr) const;

private:
    struct Pair {
        ClientId     client = 0;
        InstrumentId instrument = 0;
        std::unique_ptr<RiskEngine> engine;
        Price        mark = 0;
        AccountExposure x;     // this pair's contribution to its account, at `mark`
    };
    struct Account {
        std::string   name;
        AccountLimits limits;
        AccountExposure x;
        bool          killed = false;
        Price         peak_gross = 0;
        std::int64_t  peak_open = 0;
        std::vector<TimestampNs> rate_ring;  // approval times, when a rate limit is set
        std::size_t   rate_next = 0;
        std::uint64_t rate_count = 0;
        std::vector<PairId> pairs;
    };
    static bool value_pair(const RiskExposure& e, Price mark, AccountExposure& out);
    bool refresh(Pair& p, Account& a, Price mark);   // false on overflow (nothing changed)
    AccountResult record(AccountResult r, RiskResult sym, const Pair& p, const OrderIntent& what, Price px,
                         std::int64_t value, std::int64_t limit, ReservationId id, TimestampNs now);

    const InstrumentMaster& master_;
    RiskLimits             symbol_limits_;
    std::size_t            pair_log_capacity_;
    std::vector<Account>   accounts_;
    std::vector<Pair>      pairs_;
    std::unordered_map<std::uint64_t, PairId> pair_index_;  // (client << 32 | instrument) -> pair; set-up only
    std::vector<AccountDecisionRecord> log_;
    std::uint64_t seq_ = 0;
    std::array<std::uint64_t, static_cast<std::size_t>(AccountResult::Count_)> counts_{};
    std::array<std::uint64_t, static_cast<std::size_t>(RiskResult::Count_)> symbol_counts_{};
};

}  // namespace oms
