#include "strategy.h"

#include "time_util.h"

#include <algorithm>
#include <iterator>
#include <stdexcept>
#include <utility>

namespace oms {

// ---- PeriodicStrategy -------------------------------------------------------

PeriodicStrategy::PeriodicStrategy(Side side, std::uint64_t every_n, Qty qty)
    : side_(side), every_n_(every_n), qty_(qty) {
    if (every_n_ == 0) throw std::invalid_argument("every_n must be > 0");
}

std::optional<OrderIntent> PeriodicStrategy::on_market(const MarketState& m, const PositionView& /*p*/) {
    if (!m.valid) return std::nullopt;
    if (++ticks_seen_ % every_n_ != 0) return std::nullopt;

    OrderIntent intent;
    intent.side = side_;
    intent.type = OrderType::Market;
    intent.qty = qty_;
    return intent;
}

// ---- schedules --------------------------------------------------------------

std::size_t bucket_count(std::int32_t start_sec, std::int32_t end_sec, std::int32_t interval_sec) {
    if (interval_sec <= 0) throw std::invalid_argument("interval must be > 0");
    if (end_sec <= start_sec) throw std::invalid_argument("end must be after start");
    return static_cast<std::size_t>((end_sec - start_sec + interval_sec - 1) / interval_sec);
}

std::vector<ScheduleStep> build_schedule(Qty parent_qty, std::int32_t start_sec, std::int32_t interval_sec,
                                         const std::vector<Qty>& weights) {
    if (parent_qty <= 0) throw std::invalid_argument("parent qty must be > 0");
    if (interval_sec <= 0) throw std::invalid_argument("interval must be > 0");
    if (weights.empty()) throw std::invalid_argument("schedule needs at least one bucket");

    Qty total = 0;
    for (Qty w : weights) {
        if (w < 0) throw std::invalid_argument("negative bucket weight");
        total += w;
    }
    if (total == 0) throw std::invalid_argument("all bucket weights are zero");

    std::vector<ScheduleStep> steps;
    steps.reserve(weights.size());
    Qty cum_weight = 0;
    for (std::size_t i = 0; i < weights.size(); ++i) {
        cum_weight += weights[i];
        ScheduleStep s;
        s.start_sec = start_sec + static_cast<std::int32_t>(i) * interval_sec;
        s.cum_qty = parent_qty * cum_weight / total;  // floor; the last one is exact
        steps.push_back(s);
    }
    return steps;
}

// ---- ScheduleStrategy -------------------------------------------------------

ScheduleStrategy::ScheduleStrategy(Side side, std::vector<ScheduleStep> steps, std::int32_t end_sec,
                                   Qty max_child_qty)
    : side_(side), steps_(std::move(steps)), end_sec_(end_sec), max_child_qty_(max_child_qty) {
    if (steps_.empty()) throw std::invalid_argument("empty schedule");
    if (max_child_qty_ <= 0) throw std::invalid_argument("max child qty must be > 0");
    for (std::size_t i = 1; i < steps_.size(); ++i) {
        if (steps_[i].start_sec <= steps_[i - 1].start_sec) throw std::invalid_argument("schedule times must increase");
        if (steps_[i].cum_qty < steps_[i - 1].cum_qty) throw std::invalid_argument("schedule qty must not decrease");
    }
    if (end_sec_ <= steps_.back().start_sec) throw std::invalid_argument("end must be after the last step");
}

Qty ScheduleStrategy::target_at(std::int32_t sec_of_day) const {
    const auto after = std::upper_bound(steps_.begin(), steps_.end(), sec_of_day,
                                        [](std::int32_t t, const ScheduleStep& s) { return t < s.start_sec; });
    return after == steps_.begin() ? 0 : std::prev(after)->cum_qty;
}

std::optional<OrderIntent> ScheduleStrategy::on_market(const MarketState& m, const PositionView& p) {
    if (!m.valid) return std::nullopt;

    const std::int32_t now = ist_seconds_of_day(m.ts_ns);
    if (now >= end_sec_) return std::nullopt;

    // Progress = what has filled + what could still fill (every live order's reservation,
    // including pending cancels and the larger terms of a pending replace). Counting the
    // reservation stops the schedule from sending more while earlier orders are working.
    const Qty done = side_ == Side::Buy ? p.filled_buy_qty + p.open_buy_qty : p.filled_sell_qty + p.open_sell_qty;
    const Qty need = target_at(now) - done;
    if (need <= 0) return std::nullopt;

    OrderIntent intent;
    intent.side = side_;
    intent.type = OrderType::Market;
    intent.qty = std::min(need, max_child_qty_);
    return intent;
}

}  // namespace oms
