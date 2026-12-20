#include "exec_algos.h"

#include "time_util.h"

#include <algorithm>
#include <stdexcept>
#include <string>

namespace oms {

namespace {

Qty filled_of(const PositionView& p, Side s) { return s == Side::Buy ? p.filled_buy_qty : p.filled_sell_qty; }
Qty open_of(const PositionView& p, Side s) { return s == Side::Buy ? p.open_buy_qty : p.open_sell_qty; }

// A live order the strategy may cancel or replace now (no request of ours is outstanding on it).
bool actionable(const Order& o) {
    return o.status == OrderStatus::Working || o.status == OrderStatus::PartiallyFilled;
}

// Onto the price grid, on the passive side: a buy rounds down, a sell rounds up.
Price to_grid(Side s, Price px, Price tick) {
    if (tick <= 1) return px;
    const Price down = px - px % tick;
    return s == Side::Buy || down == px ? down : down + tick;
}

// Never pay more than the parent limit (buy) or sell below it (sell).
Price within_limit(Side s, Price px, Price limit) {
    if (limit <= 0) return px;
    return s == Side::Buy ? std::min(px, limit) : std::max(px, limit);
}

// A liquidity-taking child: market, or an IOC at the parent limit. nullopt while the touch is
// beyond the limit.
std::optional<OrderIntent> taking_intent(const ParentOrder& parent, const MarketState& m, Qty qty) {
    OrderIntent i;
    i.side = parent.side;
    i.qty = qty;
    if (parent.limit_px > 0) {
        const bool beyond = parent.side == Side::Buy ? m.ask > parent.limit_px : m.bid < parent.limit_px;
        if (beyond) return std::nullopt;
        i.type = OrderType::Limit;
        i.limit_px = parent.limit_px;
        i.tif = TimeInForce::Ioc;
    } else {
        i.type = OrderType::Market;
    }
    return i;
}

OrderIntent resting_intent(Side side, Qty qty, Price px) {
    OrderIntent i;
    i.side = side;
    i.type = OrderType::Limit;
    i.qty = qty;
    i.limit_px = px;
    i.tif = TimeInForce::Day;
    return i;
}

}  // namespace

const char* to_string(Urgency u) {
    switch (u) {
        case Urgency::Low: return "low";
        case Urgency::Medium: return "medium";
        case Urgency::High: return "high";
    }
    return "?";
}

Urgency parse_urgency(const std::string& s) {
    if (s == "low") return Urgency::Low;
    if (s == "medium") return Urgency::Medium;
    if (s == "high") return Urgency::High;
    throw std::invalid_argument("urgency must be low, medium or high, got '" + s + "'");
}

void validate(const ParentOrder& p) {
    if (p.qty <= 0) throw std::invalid_argument("parent qty must be > 0");
    if (p.max_child <= 0) throw std::invalid_argument("max child qty must be > 0");
    if (p.end_sec <= p.start_sec) throw std::invalid_argument("window end must be after its start");
    if (p.tick_size <= 0) throw std::invalid_argument("tick size must be > 0");
    if (p.limit_px < 0 || p.limit_px % p.tick_size != 0) {
        throw std::invalid_argument("parent limit must be >= 0 and on the tick grid");
    }
}

// ---- POV ------------------------------------------------------------------------------------

Qty PovStrategy::pov_target(Qty ext, std::int64_t rate_bps) {
    if (ext <= 0 || rate_bps <= 0) return 0;
    // ext <= ~4e12 shares and rate < 1e4: the product fits in 64 bits.
    return ext * rate_bps / (10'000 - rate_bps);
}

PovStrategy::PovStrategy(const ParentOrder& parent, const PovParams& params) : parent_(parent), params_(params) {
    validate(parent_);
    if (params_.rate_bps <= 0 || params_.rate_bps >= 10'000) throw std::invalid_argument("POV rate must be in (0, 100%)");
    if (params_.max_rate_bps < params_.rate_bps || params_.max_rate_bps >= 10'000) {
        throw std::invalid_argument("POV max rate must be >= the rate and < 100%");
    }
    if (params_.catchup_sec < 0 || params_.finish_margin_sec < 0 ||
        params_.finish_margin_sec >= std::max(params_.catchup_sec, 1)) {
        throw std::invalid_argument("POV catch-up window must be >= 0 and longer than the finish margin");
    }
    if (params_.min_child <= 0) throw std::invalid_argument("POV min child must be > 0");
}

std::optional<OrderIntent> PovStrategy::on_market(const MarketState& m, const PositionView& p) {
    if (!m.valid) return std::nullopt;
    const Qty cum_before = prev_cum_;
    prev_cum_ = m.cum_volume;
    const std::int32_t now = ist_seconds_of_day(m.ts_ns);
    if (now < parent_.start_sec || now >= parent_.end_sec) return std::nullopt;
    if (!started_) {  // volume printed before the window is not ours to follow
        started_ = true;
        vol0_ = cum_before;
    }

    const Qty filled = filled_of(p, parent_.side);
    const Qty done = filled + open_of(p, parent_.side);
    Qty ext = m.cum_volume - vol0_;
    if (params_.tape_includes_own) ext -= filled;  // our own prints are not the market's volume
    ext = std::max<Qty>(ext, 0);

    const std::int32_t catch_start = parent_.end_sec - params_.catchup_sec;
    const bool final_window = parent_.urgency != Urgency::Low && params_.catchup_sec > 0 && now >= catch_start;
    if (!final_window) {
        ext_pre_ = ext;
        ext_post_ = 0;
        target_ = pov_target(ext_pre_, params_.rate_bps);
    } else {
        ext_post_ = std::max<Qty>(ext - ext_pre_, 0);
        target_ = pov_target(ext_pre_, params_.rate_bps) + pov_target(ext_post_, params_.max_rate_bps);
        if (parent_.urgency == Urgency::High) {
            if (done_at_catchup_ < 0) done_at_catchup_ = done;
            const std::int64_t span = params_.catchup_sec - params_.finish_margin_sec;
            const std::int64_t into = std::min<std::int64_t>(now - catch_start, span);
            const Qty line = done_at_catchup_ + (parent_.qty - done_at_catchup_) * into / span;
            target_ = std::max(target_, line);
        }
    }
    target_ = std::min(target_, parent_.qty);

    const Qty need = target_ - done;
    if (need <= 0) return std::nullopt;
    const Qty remaining = parent_.qty - done;
    if (need < params_.min_child && need < remaining) return std::nullopt;  // too small, unless it is the last
    return taking_intent(parent_, m, std::min(need, parent_.max_child));
}

// ---- Iceberg --------------------------------------------------------------------------------

IcebergStrategy::IcebergStrategy(const ParentOrder& parent, const IcebergParams& params)
    : parent_(parent), params_(params) {
    validate(parent_);
    if (params_.display_qty <= 0) throw std::invalid_argument("iceberg display qty must be > 0");
    if (params_.display_qty > parent_.max_child) {
        throw std::invalid_argument("iceberg display qty must be <= the max child qty (risk's fat-finger limit)");
    }
    if (params_.reprice_ticks < 0) throw std::invalid_argument("iceberg reprice ticks must be >= 0");
}

Price IcebergStrategy::peg(const MarketState& m) const {
    const bool buy = parent_.side == Side::Buy;
    const Price t = parent_.tick_size;
    Price px = 0;
    switch (parent_.urgency) {
        case Urgency::Low: px = buy ? m.bid - t : m.ask + t; break;
        case Urgency::Medium: px = buy ? m.bid : m.ask; break;
        case Urgency::High: px = buy ? m.ask : m.bid; break;
    }
    return within_limit(parent_.side, to_grid(parent_.side, px, t), parent_.limit_px);
}

void IcebergStrategy::amend(Qty new_qty, Price new_limit) {
    if (new_qty <= 0) throw std::invalid_argument("iceberg amend: qty must be > 0 (use cancel_all to stop)");
    if (new_limit < 0 || new_limit % parent_.tick_size != 0) {
        throw std::invalid_argument("iceberg amend: limit must be >= 0 and on the tick grid");
    }
    parent_.qty = new_qty;
    parent_.limit_px = new_limit;
    amend_pending_ = true;
}

void IcebergStrategy::cancel_all() { stopped_ = true; }

void IcebergStrategy::manage(const MarketState& m, OrderControl& ctl) {
    const Order* o = child_ ? ctl.order(child_) : nullptr;
    if (child_ && (o == nullptr || o->is_terminal())) {  // done: filled, or cancelled / rejected by the exchange
        if (o) filled_done_ += o->cum_qty;
        child_ = 0;
        o = nullptr;
    }
    if (!m.valid) return;
    const std::int32_t now = ist_seconds_of_day(m.ts_ns);
    if (now >= parent_.end_sec) stopped_ = true;
    if (o == nullptr) {
        amend_pending_ = false;  // the next child is sized and priced from the new parent
        return;
    }
    if (!actionable(*o)) return;  // a request of ours is outstanding, or it is uncertain: wait

    if (stopped_) {
        ctl.cancel(child_);
        return;
    }
    if (amend_pending_) {
        amend_pending_ = false;
        const Qty allowed = parent_.qty - filled_done_;  // the most this child may total
        if (allowed <= o->cum_qty) {
            ctl.cancel(child_);  // the new parent is already filled
            return;
        }
        const Qty new_qty = std::min(o->qty, allowed);
        const Price new_px = within_limit(parent_.side, o->limit_px, parent_.limit_px);
        if (new_qty != o->qty || new_px != o->limit_px) ctl.replace(child_, new_qty, new_px);
        return;
    }
    if (params_.reprice_ticks > 0) {
        const Price want = peg(m);
        const Price gap = want > o->limit_px ? want - o->limit_px : o->limit_px - want;
        if (want > 0 && gap >= params_.reprice_ticks * parent_.tick_size) ctl.replace(child_, o->qty, want);
    }
}

std::optional<OrderIntent> IcebergStrategy::on_market(const MarketState& m, const PositionView& p) {
    if (!m.valid || stopped_ || child_ != 0) return std::nullopt;  // one visible child at a time
    const std::int32_t now = ist_seconds_of_day(m.ts_ns);
    if (now < parent_.start_sec || now >= parent_.end_sec) return std::nullopt;
    if (open_of(p, parent_.side) > 0) return std::nullopt;  // something of ours is still out (e.g. uncertain)
    const Qty remaining = parent_.qty - filled_done_;
    if (remaining <= 0) return std::nullopt;
    const Price px = peg(m);
    if (px <= 0) return std::nullopt;
    return resting_intent(parent_.side, std::min(params_.display_qty, remaining), px);
}

void IcebergStrategy::on_sent(OrderId id, const OrderIntent& /*intent*/) {
    child_ = id;
    ++children_;
}

// ---- Passive --------------------------------------------------------------------------------

PassiveStrategy::PassiveStrategy(const ParentOrder& parent, const PassiveParams& params, std::vector<ScheduleStep> steps)
    : parent_(parent), params_(params), steps_(std::move(steps)) {
    validate(parent_);
    if (steps_.empty()) throw std::invalid_argument("passive: empty schedule");
    for (std::size_t i = 1; i < steps_.size(); ++i) {
        if (steps_[i].start_sec <= steps_[i - 1].start_sec || steps_[i].cum_qty < steps_[i - 1].cum_qty) {
            throw std::invalid_argument("passive: schedule must increase");
        }
    }
    if (steps_.back().cum_qty != parent_.qty) throw std::invalid_argument("passive: schedule must end at the parent qty");
    if (params_.offset_ticks < 0 || params_.reprice_ticks < 0 || params_.catchup_sec < 0) {
        throw std::invalid_argument("passive: offsets and windows must be >= 0");
    }
}

Qty PassiveStrategy::target_at(std::int32_t sec) const {
    const auto after = std::upper_bound(steps_.begin(), steps_.end(), sec,
                                        [](std::int32_t t, const ScheduleStep& s) { return t < s.start_sec; });
    return after == steps_.begin() ? 0 : std::prev(after)->cum_qty;
}

Qty PassiveStrategy::tolerance() const {
    const std::int64_t pct = parent_.urgency == Urgency::Low ? 10 : parent_.urgency == Urgency::Medium ? 5 : 2;
    return parent_.qty * pct / 100;
}

bool PassiveStrategy::in_final_window(std::int32_t now) const {
    return parent_.urgency != Urgency::Low && params_.catchup_sec > 0 && now >= parent_.end_sec - params_.catchup_sec;
}

Price PassiveStrategy::passive_px(const MarketState& m) const {
    const Price off = params_.offset_ticks * parent_.tick_size;
    const Price px = parent_.side == Side::Buy ? m.bid - off : m.ask + off;
    return within_limit(parent_.side, to_grid(parent_.side, px, parent_.tick_size), parent_.limit_px);
}

void PassiveStrategy::manage(const MarketState& m, OrderControl& ctl) {
    const Order* o = child_ ? ctl.order(child_) : nullptr;
    if (child_ && (o == nullptr || o->is_terminal())) {
        child_ = 0;
        o = nullptr;
    }
    child_leaves_ = o ? o->qty - o->cum_qty : 0;
    if (o == nullptr || !m.valid || !actionable(*o)) return;

    const std::int32_t now = ist_seconds_of_day(m.ts_ns);
    if (now >= parent_.end_sec || in_final_window(now) || cut_child_) {  // done, or about to take the rest
        cut_child_ = false;
        ctl.cancel(child_);
        return;
    }
    if (params_.reprice_ticks > 0) {
        const Price want = passive_px(m);
        const Price gap = want > o->limit_px ? want - o->limit_px : o->limit_px - want;
        if (want > 0 && gap >= params_.reprice_ticks * parent_.tick_size && ctl.replace(child_, o->qty, want)) {
            ++reprices_;
        }
    }
}

std::optional<OrderIntent> PassiveStrategy::on_market(const MarketState& m, const PositionView& p) {
    if (!m.valid) return std::nullopt;
    const std::int32_t now = ist_seconds_of_day(m.ts_ns);
    if (now < parent_.start_sec || now >= parent_.end_sec) return std::nullopt;

    const Qty filled = filled_of(p, parent_.side);
    const Qty open = open_of(p, parent_.side);
    const Qty taking_open = std::max<Qty>(open - child_leaves_, 0);  // our liquidity-taking orders still out
    const bool final_window = in_final_window(now);
    const Qty target_now = final_window ? parent_.qty : target_at(now);
    const Qty tol = final_window ? 0 : tolerance();

    // Behind by more than the tolerance: take liquidity for the excess.
    const Qty shortfall = target_now - tol - filled - taking_open;
    if (shortfall > 0) {
        const Qty room = parent_.qty - filled - open;
        const Qty q = std::min({shortfall, parent_.max_child, room});
        if (q > 0) return taking_intent(parent_, m, q);
        if (child_ != 0) cut_child_ = true;  // the passive child holds the room: cancel it next tick
        return std::nullopt;
    }
    if (child_ != 0 || final_window) return std::nullopt;

    // Rest the next step's worth.
    const auto after = std::upper_bound(steps_.begin(), steps_.end(), now,
                                        [](std::int32_t t, const ScheduleStep& s) { return t < s.start_sec; });
    const Qty next_target = after == steps_.end() ? parent_.qty : after->cum_qty;
    const Qty q = std::min(parent_.max_child, next_target - filled - open);
    const Price px = passive_px(m);
    if (q <= 0 || px <= 0) return std::nullopt;
    return resting_intent(parent_.side, q, px);
}

void PassiveStrategy::on_sent(OrderId id, const OrderIntent& intent) {
    if (intent.type == OrderType::Limit && intent.tif == TimeInForce::Day) {
        child_ = id;
        child_leaves_ = intent.qty;
        ++passive_sent_;
    } else {
        ++crossing_sent_;
    }
}

// ---- VWAP profile ---------------------------------------------------------------------------

const char* to_string(ProfileMethod m) {
    switch (m) {
        case ProfileMethod::Sum: return "sum";
        case ProfileMethod::Median: return "median";
        case ProfileMethod::Capped: return "capped";
    }
    return "?";
}

ProfileMethod parse_profile_method(const std::string& s) {
    if (s == "sum") return ProfileMethod::Sum;
    if (s == "median") return ProfileMethod::Median;
    if (s == "capped") return ProfileMethod::Capped;
    throw std::invalid_argument("VWAP profile must be sum, median or capped, got '" + s + "'");
}

std::vector<Qty> vwap_weights(const std::vector<std::vector<Tick>>& history, std::int32_t start_sec,
                              std::int32_t end_sec, std::int32_t slice_sec, const ProfileParams& p) {
    if (p.blend_pct < 0 || p.blend_pct > 100) throw std::invalid_argument("VWAP blend must be 0..100 %");
    if (p.cap_pct <= 0) throw std::invalid_argument("VWAP cap must be > 0 %");
    const std::size_t n = bucket_count(start_sec, end_sec, slice_sec);
    const std::size_t d = history.size();
    const std::size_t first = p.lookback == 0 || d <= p.lookback ? 0 : d - p.lookback;

    constexpr Qty kPpm = 1'000'000;
    std::vector<Qty> w(n, 0);
    std::vector<std::vector<Qty>> shares;  // per day with volume: its bucket shares, ppm
    for (std::size_t h = first; h < d; ++h) {
        const std::vector<Qty> v = bucket_volumes(history[h], start_sec, end_sec, slice_sec);
        Qty total = 0;
        for (std::size_t i = 0; i < n; ++i) {
            w[i] += v[i];
            total += v[i];
        }
        if (total == 0) continue;
        std::vector<Qty> s(n);
        for (std::size_t i = 0; i < n; ++i) s[i] = v[i] * kPpm / total;
        shares.push_back(std::move(s));
    }
    if (shares.empty()) return std::vector<Qty>(n, 0);
    if (p.method == ProfileMethod::Sum && p.blend_pct == 0) return w;  // exactly the earlier profile

    if (p.method == ProfileMethod::Sum) {  // to ppm, so it can be blended with a flat profile
        Qty total = 0;
        for (Qty x : w) total += x;
        for (Qty& x : w) x = x * kPpm / total;
    } else {
        std::vector<Qty> col(shares.size());
        for (std::size_t i = 0; i < n; ++i) {
            for (std::size_t k = 0; k < shares.size(); ++k) col[k] = shares[k][i];
            std::sort(col.begin(), col.end());
            const std::size_t m = col.size();
            const Qty median = m % 2 ? col[m / 2] : (col[m / 2 - 1] + col[m / 2]) / 2;
            if (p.method == ProfileMethod::Median) {
                w[i] = median;
            } else {
                const Qty cap = median * p.cap_pct / 100;
                Qty sum = 0;
                for (Qty x : col) sum += std::min(x, cap);
                w[i] = sum / static_cast<Qty>(m);
            }
        }
    }
    if (p.blend_pct > 0) {
        const Qty flat = kPpm / static_cast<Qty>(n);
        for (Qty& x : w) x = ((100 - p.blend_pct) * x + p.blend_pct * flat) / 100;
    }
    return w;
}

// ---- tracking -------------------------------------------------------------------------------

double volume_tracking_gap_pct(const std::vector<Fill>& fills, const std::vector<Tick>& day, Qty parent_qty,
                               std::int32_t start_sec, std::int32_t end_sec, std::int32_t slice_sec) {
    const std::size_t n = bucket_count(start_sec, end_sec, slice_sec);
    const std::vector<Qty> vol = bucket_volumes(day, start_sec, end_sec, slice_sec);
    Qty total = 0;
    for (Qty v : vol) total += v;
    if (total == 0 || parent_qty <= 0) return 0;

    std::vector<Qty> ours(n, 0);  // our fills per bucket, same bucketing as the market's
    for (const Fill& f : fills) {
        const std::int32_t s = ist_seconds_of_day(f.ts_ns);
        if (s < start_sec || s >= end_sec) continue;
        ours[static_cast<std::size_t>((s - start_sec) / slice_sec)] += f.qty;
    }
    double gap = 0;
    Qty cm = 0, co = 0;
    for (std::size_t i = 0; i < n; ++i) {
        cm += vol[i];
        co += ours[i];
        const double market = static_cast<double>(cm) / static_cast<double>(total);
        const double mine = static_cast<double>(co) / static_cast<double>(parent_qty);
        gap += market > mine ? market - mine : mine - market;
    }
    return 100.0 * gap / static_cast<double>(n);
}

}  // namespace oms
