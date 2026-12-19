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
            report(ExecType::Fill, o.id, o.remaining(), o.limit_px);
        } else {
            resting_[kept++] = o;
        }
    }
    resting_.resize(kept);
}

void ExchangeSim::send_order(const Order& order) {
    if (order.qty <= 0 || (order.type == OrderType::Limit && order.limit_px <= 0)) {
        report(ExecType::Reject, order.id);
        return;
    }
    if (!has_market_) {
        report(ExecType::Reject, order.id);
        return;
    }

    report(ExecType::Ack, order.id);

    if (order.type == OrderType::Market || crosses(order.side, order.limit_px)) {
        report(ExecType::Fill, order.id, order.qty, touch_price(order.side));
    } else {
        resting_.push_back(order);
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

void ExchangeSim::report(ExecType type, OrderId id, Qty qty, Price px) {
    ExecReport r;
    r.type = type;
    r.order_id = id;
    r.last_qty = qty;
    r.last_px = px;
    r.ts_ns = now_;
    outbox_.push_back(r);
}

}  // namespace oms
