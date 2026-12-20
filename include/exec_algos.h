#pragma once

// Upgrade Phase 7: more execution algorithms, next to TWAP/VWAP (strategy.h).
//
//   PovStrategy      trade a fixed share of the volume the market trades
//   IcebergStrategy  show a small part of a large limit order; send the next part when it fills
//   PassiveStrategy  rest limit orders near the touch; cross the spread only when behind schedule
//
// Every one reads only what has happened by the current tick: the MarketState (this tick and
// totals so far), its own orders and fills, and (VWAP) whole earlier days. Nothing here can see a
// later tick: the replay hands ticks over one at a time.
//
// Simulated behaviour: fills come from the simulator's fill model (synthetic depth, see
// matching_engine.h), not from a real order book. Results say how the logic behaves under that
// model, not how it would execute on NSE.

#include "analytics.h"
#include "strategy.h"
#include "types.h"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace oms {

// How hard to push for completion. Each strategy maps it to concrete rules (documented on it).
enum class Urgency : std::uint8_t { Low, Medium, High };
const char* to_string(Urgency u);
Urgency parse_urgency(const std::string& s);  // "low" | "medium" | "high", throws otherwise

// What every Phase 7 strategy is given about its parent order.
struct ParentOrder {
    Side         side       = Side::Buy;
    Qty          qty        = 5'000;
    std::int32_t start_sec  = 9 * 3600 + 30 * 60;  // IST seconds since midnight
    std::int32_t end_sec    = 15 * 3600;
    Qty          max_child  = 500;
    Price        limit_px   = 0;                    // parent limit (paise): never pay more / sell lower. 0 = none
    Urgency      urgency    = Urgency::Medium;
    Price        tick_size  = 5;                    // the exchange's price grid, for passive prices
};
void validate(const ParentOrder& p);  // throws std::invalid_argument

// ---------------------------------------------------------------------------
// POV: percentage of volume
//
// Participation is our share of ALL volume traded in the window, ours included:
//     ours / (external + ours) = r   =>   target(t) = external(t) * r / (1 - r)
// external(t) = market volume printed since start_sec, minus our own fills if the tape includes
// them (tape_includes_own). The replayed historical tape here does not contain the simulator's
// fills, so by default nothing is subtracted; with a live tape the subtraction is what stops our
// own trades from raising our own target (a feedback loop that would run away).
//
// On every tick: need = min(parent, target) - (filled + still open); send min(need, max_child)
// if need >= min_child. A quiet tick (no volume) sends nothing. Orders are market orders, or IOC
// limits at the parent limit when there is one (and nothing at all while the touch is beyond it).
// Deadline (the last catchup_sec before end_sec), by urgency:
//   Low:    keep rate r; whatever is left at end_sec stays unfilled.
//   Medium: participate at max_rate instead of r for volume printed in the final window.
//   High:   as Medium, and also at least a straight line from what was done when the final
//           window began to the full parent at end_sec (completes unless risk or liquidity stop it).
// ---------------------------------------------------------------------------
struct PovParams {
    std::int64_t rate_bps        = 10;     // target participation, basis points of total volume (10 = 0.1%)
                                           // (AlgoConfig: 0 = calibrate each day from earlier days, Phase 8)
    std::int64_t max_rate_bps    = 30;     // in the final window, Medium / High urgency
    std::int32_t catchup_sec     = 30 * 60;
    std::int32_t finish_margin_sec = 60;  // High: the straight line reaches the parent this long before end_sec
    Qty          min_child       = 1;      // don't send orders smaller than this (except the last)
    bool         tape_includes_own = false;
};

class PovStrategy final : public Strategy {
public:
    PovStrategy(const ParentOrder& parent, const PovParams& params);

    std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) override;

    // For tests and reports.
    Qty external_volume() const { return ext_pre_ + ext_post_; }
    Qty target() const { return target_; }

    // ext * r / (1 - r), r = rate_bps / 10,000, rounded down (never over-participates).
    static Qty pov_target(Qty ext, std::int64_t rate_bps);

private:
    ParentOrder parent_;
    PovParams   params_;
    bool        started_   = false;
    Qty         prev_cum_  = 0;   // market cum volume after the previous tick
    Qty         vol0_      = 0;   // market cum volume just before the window began
    Qty         ext_pre_   = 0;   // external volume printed before the final window
    Qty         ext_post_  = 0;   // ... in it
    Qty         done_at_catchup_ = -1;
    Qty         target_    = 0;
};

// ---------------------------------------------------------------------------
// Iceberg (BROKER-SIDE replenishment)
//
// A parent of qty Q is worked as a sequence of visible child limit orders of display_qty each;
// only the current child is ever at the exchange. Rules:
//   - At most one child live. A new child is sent only when the previous one is done:
//     fully filled, or cancelled by the exchange (expired, self-trade prevention). A partial
//     fill does not replenish: the child keeps its place until it is used up.
//   - Child size = min(display_qty, Q - filled). Child price = the peg at send time:
//       Low urgency:    one tick behind our own touch (buy: bid - tick)
//       Medium:         our own touch (buy: bid)
//       High:           the opposite touch (buy: ask) - marketable, takes what is there, rests the rest
//     never beyond the parent limit. A resting child is re-pegged only if the market moves
//     reprice_ticks or more away from it (0 = never; it keeps its price, like a real iceberg).
//   - amend(new_qty, new_limit): the parent changes. The child is cut down (replace, which keeps
//     its queue place on a qty decrease in this engine) or cancelled if the new total is already
//     filled; a new limit re-prices the child (loses priority). cancel_all() stops the parent.
//   - At end_sec the child is cancelled; nothing more is sent.
//
// Broker-side vs native: a native exchange iceberg (NSE "disclosed quantity") is ONE order the
// exchange holds; the exchange refreshes the visible part itself, instantly, under the same order
// id, each refresh joining the back of the queue at the same price. Here every refresh is a NEW
// order sent by us after we learn of the fill: a new id, a fresh risk check, a round trip of
// latency during which nothing is shown, and a price we may choose again. This simulator's
// exchange has no native iceberg.
// ---------------------------------------------------------------------------
struct IcebergParams {
    Qty          display_qty   = 200;
    std::int32_t reprice_ticks = 0;    // re-peg a resting child once the touch is this many ticks away; 0 = never
};

class IcebergStrategy final : public Strategy {
public:
    IcebergStrategy(const ParentOrder& parent, const IcebergParams& params);

    std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) override;
    bool manages_orders() const override { return true; }
    void manage(const MarketState& m, OrderControl& ctl) override;
    void on_sent(OrderId id, const OrderIntent& intent) override;

    // Parent changes, applied on the next tick. new_limit 0 = no limit.
    void amend(Qty new_qty, Price new_limit);
    void cancel_all();

    OrderId child() const { return child_; }
    std::uint64_t children_sent() const { return children_; }
    std::uint64_t replenishments() const { return children_ > 0 ? children_ - 1 : 0; }
    Qty parent_qty() const { return parent_.qty; }

private:
    Price peg(const MarketState& m) const;

    ParentOrder   parent_;
    IcebergParams params_;
    OrderId       child_    = 0;      // current visible child, 0 = none
    bool          amend_pending_ = false;
    bool          stopped_  = false;  // cancel_all() or end of window
    std::uint64_t children_ = 0;
    Qty           filled_done_ = 0;   // filled by children that are finished (the live one not included)
};

// ---------------------------------------------------------------------------
// Passive limit-order execution against a schedule
//
// Follows a schedule (TWAP buckets by default) mostly by RESTING limit orders, and takes
// liquidity only to stay within a tolerance of it:
//   - One passive child at a time, priced offset_ticks behind our own touch (0 = join the bid
//     for a buy), never beyond the parent limit, sized to the NEXT schedule step:
//       min(max_child, target(next step) - filled - open).
//   - Re-priced (replace) when the touch moves reprice_ticks or more away from it.
//   - Behind: if filled < target(now) - tolerance, send a market order for the excess shortfall
//     (cutting the passive child first if it would take us over the parent).
//     tolerance by urgency: Low 10%, Medium 5%, High 2% of the parent.
//   - Final window (last catchup_sec), Medium / High: tolerance 0 and the target is the whole
//     parent: the passive child is cancelled and the rest is taken. Low: keeps resting; may
//     end unfilled.
//   - At end_sec the passive child is cancelled.
// It never assumes a fill: touching its price does nothing; only the exchange's fill reports
// move it. Under the exchange's --passive-fill through rule (the conservative queue assumption)
// a resting order fills only when the market trades through it.
// ---------------------------------------------------------------------------
struct PassiveParams {
    std::int32_t offset_ticks  = 0;
    std::int32_t reprice_ticks = 2;
    std::int32_t catchup_sec   = 30 * 60;
};

class PassiveStrategy final : public Strategy {
public:
    PassiveStrategy(const ParentOrder& parent, const PassiveParams& params, std::vector<ScheduleStep> steps);

    std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) override;
    bool manages_orders() const override { return true; }
    void manage(const MarketState& m, OrderControl& ctl) override;
    void on_sent(OrderId id, const OrderIntent& intent) override;

    Qty target_at(std::int32_t sec) const;   // schedule target (0 before the first step)
    const std::vector<ScheduleStep>& steps() const { return steps_; }
    Qty tolerance() const;
    std::uint64_t passive_sent() const { return passive_sent_; }
    std::uint64_t crossing_sent() const { return crossing_sent_; }
    std::uint64_t reprices() const { return reprices_; }
    OrderId passive_child() const { return child_; }

private:
    Price passive_px(const MarketState& m) const;
    bool in_final_window(std::int32_t now) const;

    ParentOrder               parent_;
    PassiveParams             params_;
    std::vector<ScheduleStep> steps_;
    OrderId                   child_ = 0;
    Qty                       child_leaves_ = 0;  // as of the last manage()
    bool                      cut_child_ = false; // behind, but the child takes the room left in the parent
    std::uint64_t             passive_sent_ = 0, crossing_sent_ = 0, reprices_ = 0;
};

// ---------------------------------------------------------------------------
// VWAP volume profile from earlier days
//
//   Sum:    total volume per bucket over the lookback days (the profile used so far: busy days
//           count more). Default; reproduces earlier results exactly.
//   Median: each day's bucket SHARE of its own window volume, median per bucket across days.
//           One unusual day (expiry, news) cannot drag the profile.
//   Capped: mean of the daily shares, each first capped at cap_pct % of that bucket's median.
// blend_pct then mixes in a flat (TWAP) profile: w = (1 - b) * vwap + b * flat. Useful when the
// history is short or noisy. lookback 0 = every earlier day.
// Uses only `history` (whole earlier days): never the day being traded.
// ---------------------------------------------------------------------------
enum class ProfileMethod : std::uint8_t { Sum, Median, Capped };
const char* to_string(ProfileMethod m);
ProfileMethod parse_profile_method(const std::string& s);

struct ProfileParams {
    ProfileMethod method    = ProfileMethod::Sum;
    std::size_t   lookback  = 5;
    std::int64_t  cap_pct   = 200;   // Capped: a day's share is at most 2x the median share
    std::int64_t  blend_pct = 0;     // 0 = pure VWAP, 100 = TWAP
};

// One weight per bucket of [start_sec, end_sec). All zero if no earlier day has volume there.
std::vector<Qty> vwap_weights(const std::vector<std::vector<Tick>>& history, std::int32_t start_sec,
                              std::int32_t end_sec, std::int32_t slice_sec, const ProfileParams& p);

// ---------------------------------------------------------------------------
// Post-trade: how closely the fills followed the market's own volume curve
// ---------------------------------------------------------------------------
// At the end of every bucket, |our filled share of the parent - the market's share of its window
// volume so far|, averaged over the buckets, in percentage points. 0 = traded exactly in step
// with the market (what VWAP and POV aim at). Evaluated with the day's actual volume: a
// benchmark, never an input to a strategy.
double volume_tracking_gap_pct(const std::vector<Fill>& fills, const std::vector<Tick>& day, Qty parent_qty,
                               std::int32_t start_sec, std::int32_t end_sec, std::int32_t slice_sec);

}  // namespace oms
