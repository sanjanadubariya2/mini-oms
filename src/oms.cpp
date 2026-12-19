#include "oms.h"
#include "prefault.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <stdexcept>
#include <unordered_set>

namespace oms {

void OMS::reserve(std::size_t orders, std::size_t fills) {
    // Reserved and pre-faulted (prefault.h): the first write to a fresh page costs a page
    // fault (~2 us measured on WSL2), and without this it would land on whichever order first
    // crosses a 4 KiB boundary.
    prefault(orders_, orders);
    prefault(fills_, fills == 0 ? orders : fills);
}

const Order& OMS::on_new_order(const OrderIntent& intent, TimestampNs now) {
    Order o;
    o.id = orders_.size() + 1;
    o.side = intent.side;
    o.type = intent.type;
    o.qty = intent.qty;
    o.limit_px = intent.limit_px;
    o.tif = intent.tif;
    o.status = OrderStatus::PendingNew;
    o.created_ns = now;

    ++stats_.orders;
    orders_.push_back(o);
    refresh_reservation(orders_.back());
    return orders_.back();
}

// ---------------------------------------------------------------- reservations

// What an order must hold in open_*_qty in its current state: the worst case still to fill.
Qty OMS::required_reservation(const Order& o) {
    if (o.is_terminal()) return 0;
    Qty r = o.leaves();
    if (o.pending_qty > 0) r = std::max(r, o.pending_qty - o.cum_qty);  // replace may raise it
    return std::max<Qty>(r, 0);
}

void OMS::refresh_reservation(Order& o) {
    const Qty want = required_reservation(o);
    open_qty(o.side) += want - o.reserved;
    o.reserved = want;
}

void OMS::become_uncertain(Order& o) {
    if (o.status == OrderStatus::Uncertain) return;
    o.status = OrderStatus::Uncertain;  // pending_qty is kept: the replace may have happened
    ++stats_.uncertain;
}

std::size_t OMS::mark_all_uncertain() {
    std::size_t n = 0;
    for (Order& o : orders_) {
        if (o.is_terminal() || o.status == OrderStatus::Uncertain) continue;
        become_uncertain(o);
        refresh_reservation(o);
        ++n;
    }
    return n;
}

// ---------------------------------------------------------------- requests

bool OMS::request_cancel(OrderId id) {
    Order* o = find_mutable(id);
    if (!o || (o->status != OrderStatus::Working && o->status != OrderStatus::PartiallyFilled)) {
        ++stats_.requests_refused;
        return false;
    }
    o->status = OrderStatus::PendingCancel;  // reservation unchanged until CANCELLED
    ++stats_.cancel_requests;
    return true;
}

bool OMS::request_replace(OrderId id, Qty new_qty, Price new_px) {
    Order* o = find_mutable(id);
    const bool ok = o && (o->status == OrderStatus::Working || o->status == OrderStatus::PartiallyFilled) &&
                    o->type == OrderType::Limit && new_qty > o->cum_qty && new_px > 0 &&
                    (new_qty != o->qty || new_px != o->limit_px);
    if (!ok) {
        ++stats_.requests_refused;
        return false;
    }
    o->status = OrderStatus::PendingReplace;
    o->pending_qty = new_qty;
    o->pending_px = new_px;
    refresh_reservation(*o);  // max(old leaves, new leaves) until the exchange answers
    ++stats_.replace_requests;
    return true;
}

// ---------------------------------------------------------------- reports

void OMS::record_fill(Order& o, Qty qty, Price px, TimestampNs ts) {
    o.cum_qty += qty;
    o.cum_notional += px * qty;  // fits: the exchange bounds px * qty at validation
    apply_fill(o.side, qty, px);
    fills_.push_back(Fill{o.id, o.side, qty, px, ts});
    ++stats_.fills;
    if (o.side == Side::Buy) {
        stats_.bought_qty += qty;
        stats_.buy_notional += px * qty;
    } else {
        stats_.sold_qty += qty;
        stats_.sell_notional += px * qty;
    }
}

void OMS::on_exec_report(const ExecReport& r) {
    Order* const found = find_mutable(r.order_id);
    if (!found) {
        ++stats_.unknown_order_reports;
        return anomaly("report for unknown order", r);
    }
    Order& o = *found;

    // A STATUS answer is a snapshot, not an event: its exec id is the order's last one, so it
    // must not go through duplicate detection.
    if (r.type == ExecType::Status) {
        apply_status(o, r);
        refresh_reservation(o);
        return;
    }

    // 1. Duplicates: dropped before anything else looks at them.
    if (r.exec_id != 0) {
        if (r.exec_id <= o.last_exec_id) {
            ++stats_.duplicate_reports;
            return;
        }
        o.last_exec_id = r.exec_id;
    }
    if (r.exch_order_id != 0 && o.exch_order_id == 0) o.exch_order_id = r.exch_order_id;

    if (o.status == OrderStatus::Uncertain) {
        apply_uncertain(o, r);
        refresh_reservation(o);
        return;
    }

    const OrderStatus st = o.status;
    const bool live_working = st == OrderStatus::Working || st == OrderStatus::PartiallyFilled;
    const bool pending_req = st == OrderStatus::PendingCancel || st == OrderStatus::PendingReplace;
    const OrderStatus working_status = o.cum_qty > 0 ? OrderStatus::PartiallyFilled : OrderStatus::Working;

    switch (r.type) {
        case ExecType::Ack:
            if (st != OrderStatus::PendingNew) return anomaly("ACK for an order that is not PENDING_NEW", r);
            o.status = OrderStatus::Working;
            ++stats_.acks;
            break;

        case ExecType::Reject:
            if (r.reason == ExecReason::DuplicateId && st != OrderStatus::PendingNew) {
                // The exchange refused a second submission with this id. It says nothing
                // about the original order, which keeps its state.
                ++stats_.duplicate_submission_rejects;
                return;
            }
            if (st != OrderStatus::PendingNew) return anomaly("REJECT for an order that is not PENDING_NEW", r);
            o.status = OrderStatus::Rejected;
            ++stats_.rejects;
            break;

        case ExecType::Fill: {
            if (!live_working && !pending_req) return anomaly("FILL for an order that is not live", r);
            if (r.last_qty <= 0 || r.last_qty > o.leaves()) return anomaly("FILL qty invalid or overfills order", r);
            if (r.last_px <= 0) return anomaly("FILL with non-positive price", r);
            if (r.exec_id != 0 && r.cum_qty != o.cum_qty + r.last_qty) {
                // The exchange has filled more (or less) than this OMS has seen: a report
                // went missing. The position cannot be trusted for this order any more.
                become_uncertain(o);
                refresh_reservation(o);
                return anomaly("FILL cum qty disagrees with the OMS: order now UNCERTAIN", r);
            }
            record_fill(o, r.last_qty, r.last_px, r.ts_ns);
            if (o.leaves() == 0) {
                o.status = OrderStatus::Filled;  // a pending request will be answered "too late"
                o.pending_qty = 0;
                o.pending_px = 0;
            } else if (live_working) {
                o.status = OrderStatus::PartiallyFilled;
            }  // PENDING_CANCEL / PENDING_REPLACE: stay pending, with fewer leaves
            break;
        }

        case ExecType::Cancelled:
            if (!live_working && !pending_req) return anomaly("CANCELLED for an order that is not live", r);
            if (r.last_qty != o.leaves()) return anomaly("CANCELLED qty differs from the open quantity", r);
            o.status = OrderStatus::Cancelled;
            o.pending_qty = 0;
            o.pending_px = 0;
            ++stats_.cancels;
            stats_.cancelled_qty += r.last_qty;
            break;

        case ExecType::Replaced:
            if (st != OrderStatus::PendingReplace) return anomaly("REPLACED for an order that is not PENDING_REPLACE", r);
            if (r.exec_id != 0 && (r.order_qty != o.pending_qty || r.limit_px != o.pending_px)) {
                return anomaly("REPLACED terms differ from the request", r);
            }
            o.qty = o.pending_qty;
            o.limit_px = o.pending_px;
            o.pending_qty = 0;
            o.pending_px = 0;
            o.status = working_status;
            ++stats_.replaces;
            break;

        case ExecType::Status:  // handled above
            break;

        case ExecType::CancelReject: {
            const bool for_cancel = r.response_to == ResponseTo::Cancel;
            const bool for_replace = r.response_to == ResponseTo::Replace;
            if (!for_cancel && !for_replace) return anomaly("CANCEL_REJECT answering nothing", r);
            ++(for_cancel ? stats_.cancel_rejects : stats_.replace_rejects);
            if (o.is_terminal()) {  // the order finished first: the expected race, nothing to undo
                ++stats_.late_rejects;
                return;
            }
            const OrderStatus expected = for_cancel ? OrderStatus::PendingCancel : OrderStatus::PendingReplace;
            if (st != expected) return anomaly("CANCEL_REJECT without a matching pending request", r);
            o.pending_qty = 0;  // a rejected replace leaves the old terms in force
            o.pending_px = 0;
            o.status = working_status;
            break;
        }
    }
    refresh_reservation(o);
}

// An UNCERTAIN order accepts any v3 report, which carries the exchange's view (cum, leaves,
// current terms), and takes its state from it. The fill itself is still applied from
// last_qty / last_px only when it is consistent with the OMS's cum qty.
void OMS::apply_uncertain(Order& o, const ExecReport& r) {
    if (r.exec_id == 0) return anomaly("report without exec id for an UNCERTAIN order", r);
    switch (r.type) {
        case ExecType::Fill:
            if (r.last_qty <= 0 || r.last_px <= 0 || r.cum_qty != o.cum_qty + r.last_qty) {
                return anomaly("FILL inconsistent with an UNCERTAIN order", r);
            }
            record_fill(o, r.last_qty, r.last_px, r.ts_ns);
            break;
        case ExecType::Reject:
            if (o.cum_qty != 0) return anomaly("REJECT for an UNCERTAIN order that has fills", r);
            o.status = OrderStatus::Rejected;
            ++stats_.rejects;
            o.pending_qty = 0;
            return;
        case ExecType::Ack:
        case ExecType::Replaced:
        case ExecType::Cancelled:
        case ExecType::CancelReject:
        case ExecType::Status:
            break;
    }
    if (r.cum_qty != o.cum_qty) return anomaly("report cum qty disagrees with an UNCERTAIN order: still UNCERTAIN", r);
    if (r.order_qty > 0) {  // adopt the exchange's current terms
        o.qty = r.order_qty;
        o.limit_px = r.limit_px;
    }
    o.pending_qty = 0;
    o.pending_px = 0;
    if (r.type == ExecType::Cancelled) {
        o.status = OrderStatus::Cancelled;
        ++stats_.cancels;
        stats_.cancelled_qty += r.last_qty;
    } else if (o.leaves() == 0) {
        o.status = OrderStatus::Filled;
    } else {
        o.status = o.cum_qty > 0 ? OrderStatus::PartiallyFilled : OrderStatus::Working;
    }
}

// The exchange's view of one order (Phase 3 reconciliation). For an UNCERTAIN order it settles
// the state, provided the exchange's filled quantity equals what this OMS has applied: the
// replay that precedes reconciliation delivers every fill, so a difference means a fill the OMS
// can never see, and the order stays UNCERTAIN. For any other order it is only a check.
void OMS::apply_status(Order& o, const ExecReport& r) {
    ++stats_.status_reports;
    if (r.exec_id > o.last_exec_id) o.last_exec_id = r.exec_id;
    if (r.reason == ExecReason::NotReceived) {
        if (o.cum_qty != 0 || (o.status != OrderStatus::Uncertain && o.status != OrderStatus::PendingNew)) {
            ++stats_.status_mismatches;
            become_uncertain(o);
            return anomaly("STATUS says not received for an order with history", r);
        }
        // It never reached the exchange (lost with the connection). It will not arrive later:
        // the old connection is closed and the exchange rejects a re-used id. Safe to end it.
        o.status = OrderStatus::Rejected;
        o.pending_qty = 0;
        o.pending_px = 0;
        ++stats_.rejects;
        ++stats_.not_received;
        ++stats_.reconciled;
        return;
    }
    if (r.cum_qty != o.cum_qty) {
        ++stats_.status_mismatches;
        become_uncertain(o);
        return anomaly("STATUS cum qty disagrees with the OMS: order stays UNCERTAIN", r);
    }
    if (r.exch_order_id != 0 && o.exch_order_id == 0) o.exch_order_id = r.exch_order_id;
    if (o.status != OrderStatus::Uncertain) return;  // a check only, and it agreed
    if (r.order_qty > 0) {  // the exchange's current terms win (a replace may or may not have happened)
        o.qty = r.order_qty;
        o.limit_px = r.limit_px;
    }
    o.pending_qty = 0;
    o.pending_px = 0;
    if (r.leaves_qty > 0) {
        o.status = o.cum_qty > 0 ? OrderStatus::PartiallyFilled : OrderStatus::Working;
    } else if (o.cum_qty == o.qty) {
        o.status = OrderStatus::Filled;
    } else if (r.exch_order_id == 0) {
        o.status = OrderStatus::Rejected;
        ++stats_.rejects;
    } else {
        o.status = OrderStatus::Cancelled;
        ++stats_.cancels;
        stats_.cancelled_qty += o.qty - o.cum_qty;
    }
    ++stats_.reconciled;
}

std::size_t OMS::uncertain_orders() const {
    return static_cast<std::size_t>(std::count_if(orders_.begin(), orders_.end(),
                                                  [](const Order& o) { return o.status == OrderStatus::Uncertain; }));
}

std::vector<OrderId> OMS::uncertain_ids() const {
    std::vector<OrderId> ids;
    for (const Order& o : orders_) {
        if (o.status == OrderStatus::Uncertain) ids.push_back(o.id);
    }
    return ids;
}

ExecId OMS::max_exec_id() const {
    ExecId m = 0;
    for (const Order& o : orders_) m = std::max(m, o.last_exec_id);
    return m;
}

// Position accounting with an exact cost basis.
//  - Same direction as the position (or flat): add to it, add px*qty to the cost.
//  - Opposite direction: close up to |position| shares, realize P&L against the
//    average cost, then open whatever is left in the new direction.
void OMS::apply_fill(Side side, Qty qty, Price px) {
    const Qty dir = side == Side::Buy ? 1 : -1;

    if (position_ == 0 || (position_ > 0) == (dir > 0)) {
        position_ += dir * qty;
        open_cost_ += px * qty;
        return;
    }

    const Qty abs_pos = std::llabs(position_);
    const Qty closing = std::min(qty, abs_pos);
    // Closing the whole position removes the whole cost exactly, so rounding
    // in the partial case never accumulates past the current position.
    const Price removed_cost = closing == abs_pos ? open_cost_ : open_cost_ * closing / abs_pos;
    const Price proceeds = px * closing;

    realized_pnl_ += position_ > 0 ? proceeds - removed_cost   // sold long shares
                                   : removed_cost - proceeds;  // bought back short shares
    open_cost_ -= removed_cost;
    position_ += dir * closing;

    const Qty opening = qty - closing;  // the fill flipped the position
    if (opening > 0) {
        position_ += dir * opening;
        open_cost_ = px * opening;
    }
}

PositionView OMS::view(Price mark) const {
    PositionView v;
    v.position = position_;
    v.open_buy_qty = open_buy_qty_;
    v.open_sell_qty = open_sell_qty_;
    v.filled_buy_qty = stats_.bought_qty;
    v.filled_sell_qty = stats_.sold_qty;
    v.realized_pnl = realized_pnl_;

    const Qty abs_pos = std::llabs(position_);
    if (abs_pos > 0) {
        v.avg_px = (open_cost_ + abs_pos / 2) / abs_pos;  // rounded to the nearest paisa
        v.unrealized_pnl = position_ > 0 ? mark * abs_pos - open_cost_ : open_cost_ - mark * abs_pos;
    }
    return v;
}

const Order* OMS::find(OrderId id) const {
    return id >= 1 && id <= orders_.size() ? &orders_[static_cast<std::size_t>(id - 1)] : nullptr;
}

std::size_t OMS::open_orders() const {
    return static_cast<std::size_t>(
        std::count_if(orders_.begin(), orders_.end(), [](const Order& o) { return o.is_open(); }));
}

std::size_t OMS::late_fill_orders() const {
    std::unordered_set<OrderId> late;
    for (const Fill& f : fills_) {
        const Order* o = find(f.order_id);
        if (o && f.ts_ns != o->created_ns) late.insert(f.order_id);
    }
    return late.size();
}

void OMS::write_fills_csv(const std::string& path) const {
    std::ofstream out(path);
    if (!out) throw std::runtime_error("cannot write " + path);
    out << "ts_ns,order_id,side,qty,px\n";
    for (const Fill& f : fills_) {
        out << f.ts_ns << ',' << f.order_id << ',' << to_string(f.side) << ',' << f.qty << ','
            << format_price(f.px) << '\n';
    }
}

bool OMS::check_invariants(std::string* why) const {
    const auto fail = [why](const std::string& w) {
        if (why) *why = w;
        return false;
    };
    std::vector<Qty> cum(orders_.size(), 0);
    std::vector<Price> notional(orders_.size(), 0);
    Qty bought = 0, sold = 0;
    Price buy_n = 0, sell_n = 0;
    for (const Fill& f : fills_) {
        if (f.order_id < 1 || f.order_id > orders_.size()) return fail("fill for an unknown order");
        cum[f.order_id - 1] += f.qty;
        notional[f.order_id - 1] += f.px * f.qty;
        (f.side == Side::Buy ? bought : sold) += f.qty;
        (f.side == Side::Buy ? buy_n : sell_n) += f.px * f.qty;
    }
    Qty res_buy = 0, res_sell = 0;
    for (std::size_t i = 0; i < orders_.size(); ++i) {
        const Order& o = orders_[i];
        const std::string id = "order " + std::to_string(o.id) + ": ";
        if (o.cum_qty != cum[i]) return fail(id + "cum qty != sum of its fills");
        if (o.cum_notional != notional[i]) return fail(id + "cum notional != sum of its fills");
        if (o.cum_qty < 0 || o.cum_qty > o.qty) return fail(id + "cum qty outside [0, qty]");
        if (o.status == OrderStatus::Filled && o.cum_qty != o.qty) return fail(id + "FILLED but leaves > 0");
        if (o.reserved != required_reservation(o)) return fail(id + "reservation does not match its state");
        (o.side == Side::Buy ? res_buy : res_sell) += o.reserved;
    }
    if (res_buy != open_buy_qty_ || res_sell != open_sell_qty_) return fail("open qty != sum of reservations");
    if (bought != stats_.bought_qty || sold != stats_.sold_qty) return fail("bought/sold != fill log");
    if (buy_n != stats_.buy_notional || sell_n != stats_.sell_notional) return fail("notional != fill log");
    if (position_ != bought - sold) return fail("position != bought - sold");
    return true;
}

void OMS::anomaly(const char* what, const ExecReport& r) {
    ++stats_.anomalies;
    std::fprintf(stderr, "OMS anomaly: %s (order %llu, %s)\n", what,
                 static_cast<unsigned long long>(r.order_id), to_string(r.type));
}

}  // namespace oms
