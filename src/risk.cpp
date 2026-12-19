#include "risk.h"

#include "checked.h"
#include "prefault.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <sys/stat.h>
#include <unistd.h>

namespace oms {

// ---- names --------------------------------------------------------------------------------

const char* to_string(RiskResult r) {
    switch (r) {
        case RiskResult::Pass:               return "pass";
        case RiskResult::InvalidOrder:       return "invalid_order";
        case RiskResult::NoMarket:           return "no_market";
        case RiskResult::CrossedMarket:      return "crossed_market";
        case RiskResult::StaleMarketData:    return "stale_market_data";
        case RiskResult::OrderQtyTooLarge:   return "order_qty_too_large";
        case RiskResult::NotionalTooLarge:   return "notional_too_large";
        case RiskResult::PriceCollar:        return "price_collar";
        case RiskResult::ParentUnknown:      return "parent_unknown";
        case RiskResult::ParentSideMismatch: return "parent_side_mismatch";
        case RiskResult::ParentQtyTooLarge:  return "parent_qty_too_large";
        case RiskResult::ParentQtyExceeded:  return "parent_qty_exceeded";
        case RiskResult::LongLimit:          return "long_limit";
        case RiskResult::ShortLimit:         return "short_limit";
        case RiskResult::GrossExposure:      return "gross_exposure";
        case RiskResult::OpenOrderLimit:     return "open_order_limit";
        case RiskResult::RateLimit:          return "rate_limit";
        case RiskResult::KillSwitch:         return "kill_switch";
        case RiskResult::Overflow:           return "overflow";
        case RiskResult::Count_:             break;
    }
    return "unknown";
}

const char* to_string(KillReason r) {
    switch (r) {
        case KillReason::None:                return "none";
        case KillReason::LossLimit:           return "loss_limit";
        case KillReason::Drawdown:            return "drawdown";
        case KillReason::Manual:              return "manual";
        case KillReason::StateFile:           return "state_file";
        case KillReason::StateFileUnreadable: return "state_file_unreadable";
    }
    return "unknown";
}

const char* to_string(RiskEvent e) {
    switch (e) {
        case RiskEvent::NewOrder:        return "new_order";
        case RiskEvent::Replace:         return "replace";
        case RiskEvent::RegisterParent:  return "register_parent";
        case RiskEvent::Adopt:           return "adopt";
        case RiskEvent::KillSwitchTrip:  return "kill_switch_trip";
        case RiskEvent::KillSwitchReset: return "kill_switch_reset";
    }
    return "unknown";
}

void RiskLimits::validate() const {
    const std::int64_t all[] = {max_order_qty,  max_order_notional, max_parent_qty,  max_long_qty,
                                max_short_qty,  max_gross_notional, max_open_orders, max_orders_per_window,
                                rate_window_ns, collar_bps,         max_md_age_ns,   max_loss,
                                max_drawdown};
    for (const std::int64_t v : all) {
        if (v < 0) throw std::invalid_argument("risk limits must not be negative");
    }
    if (max_orders_per_window != kNoLimit && max_orders_per_window > 1'000'000) {
        throw std::invalid_argument("max_orders_per_window: at most 1,000,000 (kNoLimit switches it off)");
    }
    if (rate_window_ns == 0) throw std::invalid_argument("rate_window_ns must be positive");
}

// ---- decision log -------------------------------------------------------------------------

RiskDecisionLog::RiskDecisionLog(std::size_t capacity) : ring_(std::max<std::size_t>(capacity, 1)) {}

void RiskDecisionLog::add(const RiskDecisionRecord& r) {
    ring_[static_cast<std::size_t>(total_ % ring_.size())] = r;
    ++total_;
}

const RiskDecisionRecord& RiskDecisionLog::at(std::size_t i) const {
    if (total_ <= ring_.size()) return ring_[i];
    return ring_[static_cast<std::size_t>((total_ + i) % ring_.size())];
}

bool RiskDecisionLog::write_csv(const std::string& path, const std::string& label, bool append) const {
    std::FILE* f = std::fopen(path.c_str(), append ? "a" : "w");
    if (!f) return false;
    if (std::ftell(f) == 0) {
        std::fprintf(f, "label,seq,now_ns,event,result,side,type,parent,reservation,qty,px,value,limit,kill_reason\n");
    }
    for (std::size_t i = 0; i < size(); ++i) {
        const RiskDecisionRecord& r = at(i);
        std::fprintf(f, "%s,%llu,%lld,%s,%s,%s,%s,%u,%u,%lld,%lld,%lld,%lld,%s\n", label.c_str(),
                     static_cast<unsigned long long>(r.seq), static_cast<long long>(r.now), to_string(r.event),
                     to_string(r.result), to_string(r.side), to_string(r.type), r.parent, r.reservation,
                     static_cast<long long>(r.qty), static_cast<long long>(r.px), static_cast<long long>(r.value),
                     static_cast<long long>(r.limit), to_string(r.kill));
    }
    const bool ok = std::ferror(f) == 0;
    return std::fclose(f) == 0 && ok;
}

// ---- engine -------------------------------------------------------------------------------

RiskEngine::RiskEngine(RiskLimits limits, std::size_t log_capacity) : limits_(limits), log_(log_capacity) {
    limits_.validate();
    if (limits_.max_orders_per_window != kNoLimit && limits_.max_orders_per_window > 0) {
        rate_ring_.assign(static_cast<std::size_t>(limits_.max_orders_per_window), 0);
    }
}

void RiskEngine::reserve(std::size_t orders) { prefault(res_, orders); }

Qty RiskEngine::parent_filled(ParentId p) const {
    return p >= 1 && p <= parents_.size() ? parents_[p - 1].filled : 0;
}
Qty RiskEngine::parent_reserved(ParentId p) const {
    return p >= 1 && p <= parents_.size() ? parents_[p - 1].reserved : 0;
}

ParentId RiskEngine::register_parent(Side side, Qty qty, TimestampNs now, RiskResult* why) {
    Verdict v;
    if (qty <= 0) {
        v = {RiskResult::InvalidOrder, qty, 0};
    } else if (qty > limits_.max_parent_qty) {
        v = {RiskResult::ParentQtyTooLarge, qty, limits_.max_parent_qty};
    }
    ParentId id = 0;
    if (v.result == RiskResult::Pass) {
        parents_.push_back(Parent{side, qty, 0, 0});
        id = static_cast<ParentId>(parents_.size());
    }
    OrderIntent what;
    what.side = side;
    what.qty = qty;
    decide(RiskEvent::RegisterParent, v, what, id, 0, 0, now);
    if (why) *why = v.result;
    return id;
}

// The loss limits, evaluated at every risk-increasing decision with the current mark.
RiskEngine::Verdict RiskEngine::check_kill_switch(const MarketState& m, TimestampNs now) {
    if (m.last > 0) last_mark_ = m.last;
    if (!killed_ && last_mark_ > 0) {
        Price pos_value = 0, pnl = 0;
        if (!checked_mul(x_.position, last_mark_, pos_value) || !checked_add(x_.sell_notional, -x_.buy_notional, pnl) ||
            !checked_add(pnl, pos_value, pnl)) {
            return {RiskResult::Overflow, 0, 0};
        }
        if (pnl <= -limits_.max_loss) {
            trip_kill_switch(KillReason::LossLimit, now);
            return {RiskResult::KillSwitch, pnl, -limits_.max_loss};
        }
        if (!have_peak_ || pnl > peak_pnl_) {
            peak_pnl_ = pnl;
            have_peak_ = true;
        }
        if (limits_.max_drawdown != kNoLimit) {
            Price dd = 0;
            if (!checked_add(peak_pnl_, -pnl, dd) || dd >= limits_.max_drawdown) {
                trip_kill_switch(KillReason::Drawdown, now);
                return {RiskResult::KillSwitch, dd, limits_.max_drawdown};
            }
        }
    }
    if (killed_) return {RiskResult::KillSwitch, 0, 0};
    return {};
}

RiskEngine::Verdict RiskEngine::check_market(const MarketState& m, bool md_stale, TimestampNs now) const {
    if (md_stale) return {RiskResult::StaleMarketData, 0, 0};
    if (!m.valid || m.bid <= 0 || m.ask <= 0 || m.last <= 0) return {RiskResult::NoMarket, 0, 0};
    if (m.bid >= m.ask) return {RiskResult::CrossedMarket, m.bid, m.ask};
    const std::int64_t age = now - m.ts_ns;
    if (age > limits_.max_md_age_ns) return {RiskResult::StaleMarketData, age, limits_.max_md_age_ns};
    return {};
}

// Price collar: |px - last| / last <= collar_bps / 10,000, compared without division.
RiskEngine::Verdict RiskEngine::check_price(Price px, const MarketState& m) const {
    if (limits_.collar_bps == kNoLimit) return {};
    const Price diff = px > m.last ? px - m.last : m.last - px;
    std::int64_t lhs = 0, rhs = 0;
    if (!checked_mul(diff, 10'000, lhs) || !checked_mul(limits_.collar_bps, m.last, rhs)) {
        return {RiskResult::Overflow, 0, 0};
    }
    if (lhs > rhs) return {RiskResult::PriceCollar, lhs / m.last, limits_.collar_bps};  // value in bps
    return {};
}

RiskEngine::Verdict RiskEngine::check_exposure(Side side, ParentId parent, Qty add_qty, Price add_notional,
                                               bool new_order, TimestampNs now) const {
    if (parent != 0) {
        if (parent == kInvalidParent || parent > parents_.size()) return {RiskResult::ParentUnknown, parent, 0};
        const Parent& p = parents_[parent - 1];
        if (p.side != side) return {RiskResult::ParentSideMismatch, 0, 0};
        Qty total = 0;
        if (!checked_add(p.filled, p.reserved, total) || !checked_add(total, add_qty, total)) {
            return {RiskResult::Overflow, 0, 0};
        }
        if (add_qty > 0 && total > p.qty) return {RiskResult::ParentQtyExceeded, total, p.qty};
    }

    if (add_qty > 0) {
        Qty worst = 0;
        if (side == Side::Buy) {
            if (!checked_add(x_.position, x_.reserved_buy_qty, worst) || !checked_add(worst, add_qty, worst)) {
                return {RiskResult::Overflow, 0, 0};
            }
            if (worst > limits_.max_long_qty) return {RiskResult::LongLimit, worst, limits_.max_long_qty};
        } else {
            if (!checked_add(x_.reserved_sell_qty, add_qty, worst) || !checked_add(worst, -x_.position, worst)) {
                return {RiskResult::Overflow, 0, 0};
            }
            if (worst > limits_.max_short_qty) return {RiskResult::ShortLimit, worst, limits_.max_short_qty};
        }
    }

    // Gross exposure, computed (and overflow-checked) even with no gross limit: the reserved
    // notional totals must always fit in 64 bits.
    if (add_notional > 0) {
        Price gross = 0;
        if (!checked_mul(std::llabs(x_.position), last_mark_, gross) ||
            !checked_add(gross, x_.reserved_buy_notional, gross) ||
            !checked_add(gross, x_.reserved_sell_notional, gross) || !checked_add(gross, add_notional, gross)) {
            return {RiskResult::Overflow, 0, 0};
        }
        if (gross > limits_.max_gross_notional) return {RiskResult::GrossExposure, gross, limits_.max_gross_notional};
    }

    if (new_order && x_.open_orders >= limits_.max_open_orders) {
        return {RiskResult::OpenOrderLimit, x_.open_orders + 1, limits_.max_open_orders};
    }

    if (limits_.max_orders_per_window != kNoLimit) {
        const std::int64_t cap = limits_.max_orders_per_window;
        if (cap == 0) return {RiskResult::RateLimit, 1, 0};
        // The ring holds the times of the last `cap` approvals; rate_next_ is the oldest once full.
        if (rate_count_ >= static_cast<std::uint64_t>(cap) && now - rate_ring_[rate_next_] < limits_.rate_window_ns) {
            return {RiskResult::RateLimit, cap + 1, cap};
        }
    }
    return {};
}

Price RiskEngine::reservation_px(Side side, OrderType type, Price limit_px, Price pending_px, Price touch) {
    if (type == OrderType::Market) return touch;
    const Price px = std::max(limit_px, pending_px);  // a pending replace may raise it
    // B3: a sell limit below the bid trades at the bid or better, not at its limit.
    return side == Side::Sell ? std::max(px, touch) : px;
}

void RiskEngine::set_reservation(Reservation& r, Qty qty, Price px) {
    const Price old_n = r.reserved * r.px;
    const Price new_n = qty * px;
    if (r.side == Side::Buy) {
        x_.reserved_buy_qty += qty - r.reserved;
        x_.reserved_buy_notional += new_n - old_n;
    } else {
        x_.reserved_sell_qty += qty - r.reserved;
        x_.reserved_sell_notional += new_n - old_n;
    }
    if (r.parent != 0 && r.parent <= parents_.size()) parents_[r.parent - 1].reserved += qty - r.reserved;
    r.reserved = qty;
    r.px = px;
}

void RiskEngine::apply_fills(Reservation& r, Qty cum_qty, Price cum_notional) {
    const Qty dq = cum_qty - r.cum_qty;
    const Price dn = cum_notional - r.cum_notional;
    if (dq == 0 && dn == 0) return;  // nothing new: e.g. a duplicate report the OMS ignored
    if (r.side == Side::Buy) {
        x_.position += dq;
        x_.buy_notional += dn;
    } else {
        x_.position -= dq;
        x_.sell_notional += dn;
    }
    if (r.parent != 0 && r.parent <= parents_.size()) parents_[r.parent - 1].filled += dq;
    r.cum_qty = cum_qty;
    r.cum_notional = cum_notional;
}

void RiskEngine::note_peaks() {
    peak_long_ = std::max(peak_long_, x_.worst_long());
    peak_short_ = std::max(peak_short_, x_.worst_short());
    Price gross = 0;
    if (checked_mul(std::llabs(x_.position), last_mark_, gross) && checked_add(gross, x_.reserved_buy_notional, gross) &&
        checked_add(gross, x_.reserved_sell_notional, gross)) {
        peak_gross_ = std::max(peak_gross_, gross);
    }
}

void RiskEngine::note_rate(TimestampNs now) {
    if (rate_ring_.empty()) return;
    rate_ring_[rate_next_] = now;
    rate_next_ = (rate_next_ + 1) % rate_ring_.size();
    ++rate_count_;
}

RiskResult RiskEngine::decide(RiskEvent ev, const Verdict& v, const OrderIntent& what, ParentId parent,
                              ReservationId id, Price px, TimestampNs now) {
    if (ev == RiskEvent::NewOrder || ev == RiskEvent::Replace) ++counts_[static_cast<std::size_t>(v.result)];
    RiskDecisionRecord rec;
    rec.seq = ++seq_;
    rec.now = now;
    rec.value = v.value;
    rec.limit = v.limit;
    rec.qty = what.qty;
    rec.px = px;
    rec.parent = parent;
    rec.reservation = id;
    rec.event = ev;
    rec.result = v.result;
    rec.side = what.side;
    rec.type = what.type;
    rec.kill = v.result == RiskResult::KillSwitch ? kill_reason_ : KillReason::None;
    log_.add(rec);
    return v.result;
}

RiskDecision RiskEngine::check_and_reserve(const OrderIntent& intent, ParentId parent, const MarketState& m,
                                           bool md_stale, TimestampNs now) {
    // Same order as before Phase 4 for the first checks (kill switch, then the order itself, then
    // the market), so the counters of earlier runs are reproduced.
    Verdict v = check_kill_switch(m, now);
    const Price touch = intent.side == Side::Buy ? m.ask : m.bid;
    Price px = 0, notional = 0;
    if (v.result == RiskResult::Pass &&
        (intent.qty <= 0 || (intent.type == OrderType::Limit && intent.limit_px <= 0))) {
        v = {RiskResult::InvalidOrder, intent.qty, 0};
    }
    if (v.result == RiskResult::Pass) v = check_market(m, md_stale, now);
    if (v.result == RiskResult::Pass && intent.qty > limits_.max_order_qty) {
        v = {RiskResult::OrderQtyTooLarge, intent.qty, limits_.max_order_qty};
    }
    if (v.result == RiskResult::Pass) {
        px = reservation_px(intent.side, intent.type, intent.limit_px, 0, touch);
        v = check_price(intent.type == OrderType::Limit ? intent.limit_px : touch, m);
    }
    if (v.result == RiskResult::Pass) {
        if (!checked_mul(intent.qty, px, notional)) {
            v = {RiskResult::Overflow, 0, 0};
        } else if (notional > limits_.max_order_notional) {
            v = {RiskResult::NotionalTooLarge, notional, limits_.max_order_notional};
        }
    }
    if (v.result == RiskResult::Pass) v = check_exposure(intent.side, parent, intent.qty, notional, true, now);

    ReservationId id = 0;
    if (v.result == RiskResult::Pass) {
        // The reservation, in the same call as the checks.
        Reservation r;
        r.touch_px = touch;
        r.parent = parent;
        r.side = intent.side;
        r.type = intent.type;
        r.live = true;
        res_.push_back(r);
        id = static_cast<ReservationId>(res_.size());
        set_reservation(res_.back(), intent.qty, px);
        ++x_.open_orders;
        note_rate(now);
        note_peaks();
    }
    return {decide(RiskEvent::NewOrder, v, intent, parent, id, px, now), id};
}

RiskResult RiskEngine::check_and_reserve_replace(ReservationId id, const Order& o, Qty new_qty, Price new_px,
                                                 const MarketState& m, bool md_stale, TimestampNs now) {
    OrderIntent what;
    what.side = o.side;
    what.type = o.type;
    what.qty = new_qty;
    what.limit_px = new_px;
    Reservation* r = id >= 1 && id <= res_.size() ? &res_[id - 1] : nullptr;
    const Qty new_leaves = new_qty - o.cum_qty;
    Verdict v;
    if (r == nullptr || !r->live || o.type != OrderType::Limit || new_leaves <= 0 || new_px <= 0) {
        v = {RiskResult::InvalidOrder, new_qty, 0};
        return decide(RiskEvent::Replace, v, what, r ? r->parent : 0, 0, new_px, now);
    }

    // While the replace is pending the order may fill on either terms: hold the larger of each.
    const Price new_res_px = reservation_px(o.side, o.type, new_px, 0, r->touch_px);
    const Qty   hold_qty = std::max(r->reserved, new_leaves);
    const Price hold_px = std::max(r->px, new_res_px);
    Price hold_notional = 0, new_notional = 0;
    if (!checked_mul(hold_qty, hold_px, hold_notional) || !checked_mul(new_leaves, new_res_px, new_notional)) {
        v = {RiskResult::Overflow, 0, 0};
        return decide(RiskEvent::Replace, v, what, r->parent, 0, new_px, now);
    }
    const Qty   add_qty = hold_qty - r->reserved;
    const Price add_notional = hold_notional - r->reserved * r->px;
    const bool  adds_risk = add_qty > 0 || add_notional > 0;

    if (adds_risk) v = check_kill_switch(m, now);
    if (v.result == RiskResult::Pass && adds_risk) v = check_market(m, md_stale, now);
    if (v.result == RiskResult::Pass && new_qty > limits_.max_order_qty) {
        v = {RiskResult::OrderQtyTooLarge, new_qty, limits_.max_order_qty};
    }
    if (v.result == RiskResult::Pass && m.valid && m.last > 0 && new_px != o.limit_px) v = check_price(new_px, m);
    if (v.result == RiskResult::Pass && new_notional > limits_.max_order_notional) {
        v = {RiskResult::NotionalTooLarge, new_notional, limits_.max_order_notional};
    }
    if (v.result == RiskResult::Pass && adds_risk) {
        v = check_exposure(o.side, r->parent, add_qty, add_notional, false, now);
    }
    if (v.result == RiskResult::Pass) {
        set_reservation(*r, hold_qty, hold_px);
        if (adds_risk) note_rate(now);
        note_peaks();
    }
    return decide(RiskEvent::Replace, v, what, r->parent, v.result == RiskResult::Pass ? id : 0, hold_px, now);
}

void RiskEngine::sync(ReservationId id, const Order& o) {
    if (id == 0 || id > res_.size()) return;
    Reservation& r = res_[id - 1];
    if (!r.live) return;  // released already: late or duplicate reports change nothing
    apply_fills(r, o.cum_qty, o.cum_notional);
    if (o.is_terminal()) {
        set_reservation(r, 0, r.px);  // FILLED, or CANCELLED / REJECTED confirmed by the exchange
        r.live = false;
        --x_.open_orders;
    } else {
        // Live, PENDING_CANCEL, PENDING_REPLACE or UNCERTAIN: whatever the OMS holds for it.
        set_reservation(r, o.reserved, reservation_px(r.side, r.type, o.limit_px, o.pending_px, r.touch_px));
    }
    note_peaks();
}

ReservationId RiskEngine::adopt(const Order& o, ParentId parent, TimestampNs now) {
    Reservation r;
    r.parent = parent != kInvalidParent && parent <= parents_.size() ? parent : 0;
    r.side = o.side;
    r.type = o.type;
    r.touch_px = o.limit_px > 0 ? o.limit_px : last_mark_;
    r.px = r.touch_px;
    r.live = true;
    res_.push_back(r);
    const ReservationId id = static_cast<ReservationId>(res_.size());
    ++x_.open_orders;
    sync(id, o);  // takes the fills; releases it at once if the order is already done
    OrderIntent what;
    what.side = o.side;
    what.type = o.type;
    what.qty = o.qty;
    what.limit_px = o.limit_px;
    decide(RiskEvent::Adopt, Verdict{}, what, r.parent, id, o.limit_px, now);
    return id;
}

// ---- kill switch --------------------------------------------------------------------------

void RiskEngine::log_kill(RiskEvent ev, KillReason why, TimestampNs now) {
    RiskDecisionRecord rec;
    rec.seq = ++seq_;
    rec.now = now;
    rec.event = ev;
    rec.result = ev == RiskEvent::KillSwitchTrip ? RiskResult::KillSwitch : RiskResult::Pass;
    rec.kill = why;
    log_.add(rec);
}

void RiskEngine::trip_kill_switch(KillReason why, TimestampNs now) {
    if (killed_) return;
    killed_ = true;
    kill_reason_ = why;
    kill_ts_ = now;
    log_kill(RiskEvent::KillSwitchTrip, why, now);
    if (!save_state(now)) ++state_write_errors_;  // once per trip: trading is stopping anyway
}

bool RiskEngine::reset_kill_switch(const std::string& reason, TimestampNs now) {
    if (reason.empty()) return false;  // a reset is a deliberate act with a stated reason
    const KillReason was = kill_reason_;
    killed_ = false;
    kill_reason_ = KillReason::None;
    kill_ts_ = 0;
    have_peak_ = false;  // drawdown is measured afresh from the reset
    log_kill(RiskEvent::KillSwitchReset, was, now);
    if (save_state(now)) return true;
    ++state_write_errors_;
    return false;
}

bool RiskEngine::save_state(TimestampNs now) const {
    if (state_path_.empty()) return true;
    char buf[256];
    const int n = std::snprintf(buf, sizeof buf, "mini_oms-risk-state 1\nkilled %d\nreason %s\nsince_ns %lld\n",
                                killed_ ? 1 : 0, to_string(kill_reason_),
                                static_cast<long long>(killed_ ? kill_ts_ : now));
    if (n <= 0 || static_cast<std::size_t>(n) >= sizeof buf) return false;
    // Write a temporary file, make it durable, then rename it over the old one: a crash leaves
    // either the old state or the new one, never half a file.
    const std::string tmp = state_path_ + ".tmp";
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return false;
    bool ok = ::write(fd, buf, static_cast<std::size_t>(n)) == n && ::fsync(fd) == 0;
    ok = ::close(fd) == 0 && ok;
    ok = ok && std::rename(tmp.c_str(), state_path_.c_str()) == 0;
    if (ok) {
        // The rename itself is durable only once the directory is synced.
        const std::size_t slash = state_path_.find_last_of('/');
        const std::string dir = slash == std::string::npos ? "." : state_path_.substr(0, slash == 0 ? 1 : slash);
        const int dfd = ::open(dir.c_str(), O_RDONLY);
        if (dfd >= 0) {
            ::fsync(dfd);
            ::close(dfd);
        }
    }
    return ok;
}

bool RiskEngine::attach_state_file(const std::string& path, std::string* err) {
    state_path_ = path;
    std::FILE* f = std::fopen(path.c_str(), "r");
    if (!f) {
        if (errno == ENOENT) return true;  // never tripped here: a clean start
        if (err) *err = path + ": " + std::strerror(errno);
        killed_ = true;  // fail closed
        kill_reason_ = KillReason::StateFileUnreadable;
        log_kill(RiskEvent::KillSwitchTrip, kill_reason_, 0);
        return false;
    }
    char magic[32] = {}, reason[32] = {};
    int version = 0, killed = -1;
    long long since = 0;
    const int got =
        std::fscanf(f, "%31s %d killed %d reason %31s since_ns %lld", magic, &version, &killed, reason, &since);
    std::fclose(f);
    if (got != 5 || std::strcmp(magic, "mini_oms-risk-state") != 0 || version != 1 || (killed != 0 && killed != 1)) {
        if (err) *err = path + ": not a risk state file; treating the kill switch as tripped";
        // Fail closed, and keep the bad file for whoever investigates: no save here.
        killed_ = true;
        kill_reason_ = KillReason::StateFileUnreadable;
        log_kill(RiskEvent::KillSwitchTrip, kill_reason_, 0);
        return false;
    }
    if (killed == 1) {
        killed_ = true;
        kill_reason_ = KillReason::StateFile;  // tripped in an earlier run; the file names why
        kill_ts_ = since;
        log_kill(RiskEvent::KillSwitchTrip, kill_reason_, since);
    }
    return true;
}

// ---- invariants ---------------------------------------------------------------------------

bool RiskEngine::check_invariants(std::string* why) const {
    const auto fail = [&](const char* w) {
        if (why) *why = w;
        return false;
    };
    RiskExposure e;
    std::vector<Qty> p_filled(parents_.size(), 0), p_reserved(parents_.size(), 0);
    for (const Reservation& r : res_) {
        if (r.reserved < 0) return fail("negative reservation");
        if (!r.live && r.reserved != 0) return fail("released reservation still holds quantity");
        if (r.live) ++e.open_orders;
        if (r.side == Side::Buy) {
            e.reserved_buy_qty += r.reserved;
            e.reserved_buy_notional += r.reserved * r.px;
            e.position += r.cum_qty;
            e.buy_notional += r.cum_notional;
        } else {
            e.reserved_sell_qty += r.reserved;
            e.reserved_sell_notional += r.reserved * r.px;
            e.position -= r.cum_qty;
            e.sell_notional += r.cum_notional;
        }
        if (r.parent != 0 && r.parent <= parents_.size()) {
            p_filled[r.parent - 1] += r.cum_qty;
            p_reserved[r.parent - 1] += r.reserved;
        }
    }
    if (e.open_orders != x_.open_orders) return fail("open order count");
    if (e.reserved_buy_qty != x_.reserved_buy_qty || e.reserved_sell_qty != x_.reserved_sell_qty) {
        return fail("reserved quantity");
    }
    if (e.reserved_buy_notional != x_.reserved_buy_notional || e.reserved_sell_notional != x_.reserved_sell_notional) {
        return fail("reserved notional");
    }
    if (e.position != x_.position) return fail("position");
    if (e.buy_notional != x_.buy_notional || e.sell_notional != x_.sell_notional) return fail("filled notional");
    for (std::size_t i = 0; i < parents_.size(); ++i) {
        if (p_filled[i] != parents_[i].filled || p_reserved[i] != parents_[i].reserved) return fail("parent totals");
        if (p_filled[i] + p_reserved[i] > parents_[i].qty) return fail("parent over-committed");
    }
    return true;
}

}  // namespace oms
