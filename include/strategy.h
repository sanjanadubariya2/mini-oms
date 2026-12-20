#pragma once

// Box 2: Strategy. Reads market state and position, decides what it wants to
// trade. It only expresses intent; Risk decides whether it may go out.

#include "types.h"

#include <cstdint>
#include <optional>
#include <vector>

namespace oms {

// Phase 7: what a strategy that manages its own working orders may do to them. Implemented by
// Pipeline (single-threaded only). cancel/replace go through the OMS (one request per order at a
// time) and, for replace, through risk; false = refused, nothing was sent.
class OrderControl {
public:
    virtual ~OrderControl() = default;
    virtual bool cancel(OrderId id) = 0;
    virtual bool replace(OrderId id, Qty new_qty, Price new_px) = 0;  // new_qty = total order qty
    virtual const Order* order(OrderId id) const = 0;                 // the OMS's record, null if unknown
};

class Strategy {
public:
    virtual ~Strategy() = default;

    // Called once per applied tick. Return an intent to trade, or nullopt.
    virtual std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) = 0;

    // ---- Phase 7, optional: strategies that keep orders working (iceberg, passive) ----
    // A pipeline calls manage() on every applied tick before on_market(), and on_sent() after
    // risk passed an intent and Execution sent it. Only single-threaded pipelines do this, so a
    // strategy that needs it must say so (the threaded mode refuses such strategies).
    virtual bool manages_orders() const { return false; }
    virtual void manage(const MarketState& /*m*/, OrderControl& /*ctl*/) {}
    virtual void on_sent(OrderId /*id*/, const OrderIntent& /*intent*/) {}
};

// Phase 2 placeholder: one market order of `qty` shares every `every_n` ticks.
class PeriodicStrategy final : public Strategy {
public:
    PeriodicStrategy(Side side, std::uint64_t every_n, Qty qty);

    std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) override;

private:
    Side          side_;
    std::uint64_t every_n_;
    Qty           qty_;
    std::uint64_t ticks_seen_ = 0;
};

// ---------------------------------------------------------------------------
// Scheduled execution: TWAP and VWAP
//
// A parent order ("buy 5000 between 09:30 and 15:00") is cut into time
// buckets. Each bucket gets a share of the parent proportional to its weight:
//   TWAP: every bucket weighs the same.
//   VWAP: a bucket weighs what the market traded in it on previous days.
// The schedule is the cumulative target: by the start of bucket i, have
// parent * (w_0 + ... + w_i) / sum(w) shares done.
// ---------------------------------------------------------------------------
struct ScheduleStep {
    std::int32_t start_sec = 0;  // IST seconds since midnight when this step begins
    Qty          cum_qty   = 0;  // total shares that should be done from then on
};

// Number of buckets of `interval_sec` needed to cover [start_sec, end_sec).
std::size_t bucket_count(std::int32_t start_sec, std::int32_t end_sec, std::int32_t interval_sec);

// One step per weight, bucket i starting at start_sec + i * interval_sec.
// The last step's cum_qty is exactly parent_qty. Throws on empty / all-zero /
// negative weights or non-positive parent_qty / interval.
std::vector<ScheduleStep> build_schedule(Qty parent_qty, std::int32_t start_sec, std::int32_t interval_sec,
                                         const std::vector<Qty>& weights);

// Follows a schedule by catching up: on every tick it compares the target
// with what is already done (filled + still open on our side) and sends a
// market order for the difference, at most max_child_qty at a time.
//  - Rejected or unfilled shares are retried on the next tick.
//  - Open orders count as done, so it never sends more than the parent.
//  - Sends nothing before the first step or at/after end_sec.
// Assumes it starts flat: progress is read from the OMS position.
class ScheduleStrategy final : public Strategy {
public:
    ScheduleStrategy(Side side, std::vector<ScheduleStep> steps, std::int32_t end_sec, Qty max_child_qty);

    std::optional<OrderIntent> on_market(const MarketState& m, const PositionView& p) override;

    Qty target_at(std::int32_t sec_of_day) const;  // 0 before the first step
    Qty parent_qty() const { return steps_.back().cum_qty; }
    const std::vector<ScheduleStep>& steps() const { return steps_; }

private:
    Side                      side_;
    std::vector<ScheduleStep> steps_;
    std::int32_t              end_sec_;
    Qty                       max_child_qty_;
};

}  // namespace oms
