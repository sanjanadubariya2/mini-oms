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
    o.status = OrderStatus::New;
    o.created_ns = now;

    open_qty(o.side) += o.qty;
    ++stats_.orders;
    orders_.push_back(o);
    return orders_.back();
}

void OMS::on_exec_report(const ExecReport& r) {
    Order* const found = find_mutable(r.order_id);
    if (!found) return anomaly("report for unknown order", r);
    Order& o = *found;

    switch (r.type) {
        case ExecType::Ack:
            if (o.status != OrderStatus::New) return anomaly("ACK for an order that is not NEW", r);
            o.status = OrderStatus::Acked;
            ++stats_.acks;
            return;

        case ExecType::Reject:
            if (!o.is_open()) return anomaly("REJECT for a closed order", r);
            open_qty(o.side) -= o.remaining();  // release what will now never fill
            o.status = OrderStatus::Rejected;
            ++stats_.rejects;
            return;

        case ExecType::Cancelled:
            // The exchange gave up on the rest of the order (IOC remainder, FOK, cancel,
            // expiry, disconnect). last_qty is the cancelled quantity: it must be exactly
            // what the OMS still thinks is open, or the two sides disagree.
            if (o.status != OrderStatus::Acked && o.status != OrderStatus::PartiallyFilled) {
                return anomaly("CANCELLED for an order that is not ACKED / PARTIALLY_FILLED", r);
            }
            if (r.last_qty != o.remaining()) return anomaly("CANCELLED qty differs from the open quantity", r);
            open_qty(o.side) -= o.remaining();  // release what will now never fill
            o.status = OrderStatus::Cancelled;
            ++stats_.cancels;
            stats_.cancelled_qty += r.last_qty;
            return;

        case ExecType::Fill: {
            if (o.status != OrderStatus::Acked && o.status != OrderStatus::PartiallyFilled) {
                return anomaly("FILL for an order that is not ACKED / PARTIALLY_FILLED", r);
            }
            if (r.last_qty <= 0 || r.last_qty > o.remaining()) return anomaly("FILL qty invalid or overfills order", r);
            if (r.last_px <= 0) return anomaly("FILL with non-positive price", r);

            o.filled_qty += r.last_qty;
            o.status = o.remaining() == 0 ? OrderStatus::Filled : OrderStatus::PartiallyFilled;
            open_qty(o.side) -= r.last_qty;
            apply_fill(o.side, r.last_qty, r.last_px);

            fills_.push_back(Fill{o.id, o.side, r.last_qty, r.last_px, r.ts_ns});
            ++stats_.fills;
            if (o.side == Side::Buy) {
                stats_.bought_qty += r.last_qty;
                stats_.buy_notional += r.last_px * r.last_qty;
            } else {
                stats_.sold_qty += r.last_qty;
                stats_.sell_notional += r.last_px * r.last_qty;
            }
            return;
        }
    }
    anomaly("unknown ExecType", r);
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

void OMS::anomaly(const char* what, const ExecReport& r) {
    ++stats_.anomalies;
    std::fprintf(stderr, "OMS anomaly: %s (order %llu, %s)\n", what,
                 static_cast<unsigned long long>(r.order_id), to_string(r.type));
}

}  // namespace oms
