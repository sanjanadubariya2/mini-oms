#include "exchange_sim.h"

namespace oms {

void ExchangeSim::on_tick(const Tick& t) {
    // Never trade on a tick the feed handler would reject: stale/duplicate seq, or a bad
    // price (bug B1 - an ask of 0 used to make every resting buy "cross").
    const SeqNum seq = t.seq;
    const Price bid = t.bid, ask = t.ask, last = t.last;
    if ((has_seq_ && seq <= last_seq_) || bid <= 0 || ask < bid || last <= 0) return;
    has_seq_ = true;
    last_seq_ = seq;
    has_market_ = true;
    bid_ = t.bid;
    ask_ = t.ask;
    now_ = t.ts_ns;

    // Fill resting limit orders that the new prices cross, keep the others.
    std::size_t kept = 0;
    for (std::size_t i = 0; i < resting_.size(); ++i) {
        const Order& o = resting_[i];
        if (crosses(o.side, o.limit_px)) {
            report(ExecType::Fill, o, true, o.remaining(), o.limit_px);
        } else {
            resting_[kept++] = o;
        }
    }
    resting_.resize(kept);
}

void ExchangeSim::send_order(const Order& in) {
    Order order = in;
    max_seen_id_ = std::max(max_seen_id_, order.id);
    if (order.qty <= 0 || (order.type == OrderType::Limit && order.limit_px <= 0) || !has_market_) {
        report(ExecType::Reject, order, false);  // never accepted: no exchange order id
        return;
    }
    order.exch_order_id = ++next_exch_id_;
    report(ExecType::Ack, order, false);
    if (order.type == OrderType::Market || crosses(order.side, order.limit_px)) {
        report(ExecType::Fill, order, true, order.qty, touch_price(order.side));
    } else {
        resting_.push_back(order);
    }
}

std::vector<Order>::iterator ExchangeSim::find_resting(OrderId id) {
    return std::find_if(resting_.begin(), resting_.end(), [id](const Order& o) { return o.id == id; });
}

void ExchangeSim::cancel_order(OrderId id) {
    const auto it = find_resting(id);
    if (it == resting_.end()) {
        Order unknown;
        unknown.id = id;
        report(ExecType::CancelReject, unknown, false, 0, 0,
               id != 0 && id <= max_seen_id_ ? ExecReason::TooLateToCancel : ExecReason::UnknownOrder, ResponseTo::Cancel);
        return;
    }
    const Order o = *it;
    resting_.erase(it);
    report(ExecType::Cancelled, o, false, o.qty, 0, ExecReason::UserCancel);
}

void ExchangeSim::replace_order(OrderId id, Qty new_qty, Price new_px) {
    const auto it = find_resting(id);
    if (it == resting_.end()) {
        Order unknown;
        unknown.id = id;
        report(ExecType::CancelReject, unknown, false, 0, 0,
               id != 0 && id <= max_seen_id_ ? ExecReason::TooLateToCancel : ExecReason::UnknownOrder, ResponseTo::Replace);
        return;
    }
    if (new_qty <= 0 || new_px <= 0) {  // nothing has filled (touch fills are all-or-nothing)
        report(ExecType::CancelReject, *it, false, 0, 0, ExecReason::InvalidReplace, ResponseTo::Replace);
        return;
    }
    it->qty = new_qty;
    it->limit_px = new_px;
    const Order o = *it;
    report(ExecType::Replaced, o, false);
    if (crosses(o.side, o.limit_px)) {  // the new price is marketable: fill at the touch
        resting_.erase(it);
        report(ExecType::Fill, o, true, o.qty, touch_price(o.side));
    }
}

std::vector<ExecReport> ExchangeSim::take_reports() {
    std::vector<ExecReport> out;
    out.swap(outbox_);
    return out;
}

void ExchangeSim::poll_reports(std::vector<ExecReport>& out) {
    out.insert(out.end(), outbox_.begin(), outbox_.end());
    outbox_.clear();
}

bool ExchangeSim::crosses(Side side, Price limit_px) const {
    return side == Side::Buy ? ask_ <= limit_px : bid_ >= limit_px;
}

void ExchangeSim::report(ExecType type, const Order& o, bool filled, Qty last_qty, Price last_px, ExecReason why,
                         ResponseTo to) {
    ExecReport r;
    r.type = type;
    r.order_id = o.id;
    r.last_qty = last_qty;
    r.last_px = last_px;
    r.ts_ns = now_;
    r.reason = why;
    r.exch_order_id = o.exch_order_id;
    r.exec_id = ++next_exec_id_;
    r.cum_qty = filled ? o.qty : 0;
    const bool live = type == ExecType::Ack || type == ExecType::Replaced;
    r.leaves_qty = live ? o.qty : 0;
    r.order_qty = o.qty;
    r.limit_px = o.limit_px;
    r.response_to = to;
    outbox_.push_back(r);
    if (!keep_history_ || o.id == 0) return;
    if (o.id >= known_by_id_.size()) {
        if (type == ExecType::CancelReject) return;  // about an id never accepted: nothing to remember
        known_by_id_.resize(static_cast<std::size_t>(o.id) + 1 + 1'024, 0);
    }
    std::uint32_t& slot = known_by_id_[static_cast<std::size_t>(o.id)];
    if (slot == 0) {
        if (type == ExecType::CancelReject) return;
        known_.push_back(Known{});
        slot = static_cast<std::uint32_t>(known_.size());
    }
    Known& k = known_[slot - 1];
    k.last_exec = r.exec_id;
    if (type == ExecType::CancelReject) return;  // changes nothing about the order
    k.exch_id = o.exch_order_id;
    k.qty = o.qty;
    k.px = o.limit_px;
    k.cum = r.cum_qty;
    k.leaves = r.leaves_qty;
}

ExecReport ExchangeSim::order_status(OrderId id) const {
    ExecReport r;
    r.type = ExecType::Status;
    r.order_id = id;
    r.ts_ns = now_;
    if (id == 0 || id >= known_by_id_.size() || known_by_id_[static_cast<std::size_t>(id)] == 0) {
        r.reason = ExecReason::NotReceived;
        return r;
    }
    const Known& k = known_[known_by_id_[static_cast<std::size_t>(id)] - 1];
    r.exch_order_id = k.exch_id;
    r.exec_id = k.last_exec;
    r.cum_qty = k.cum;
    r.leaves_qty = k.leaves;
    r.order_qty = k.qty;
    r.limit_px = k.px;
    return r;
}

std::size_t ExchangeSim::cancel_all(ExecReason why) {
    const std::size_t n = resting_.size();
    for (const Order& o : resting_) report(ExecType::Cancelled, o, false, o.qty, 0, why);
    resting_.clear();
    return n;
}

}  // namespace oms
