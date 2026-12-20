#include "pipeline.h"
#include "prefault.h"

#include "exchange_sim.h"
#include "journal.h"

#include <chrono>
#include <stdexcept>
#include <utility>

namespace oms {

Pipeline::Pipeline(Strategy& strategy, RiskLimits limits)
    : Pipeline(strategy, limits, std::make_unique<ExchangeSim>()) {}

Pipeline::Pipeline(Strategy& strategy, RiskLimits limits, std::unique_ptr<OrderGateway> gateway)
    : strategy_(strategy),
      gateway_(gateway ? std::move(gateway) : throw std::invalid_argument("pipeline needs a gateway")),
      own_risk_(std::make_unique<RiskEngine>(limits)),
      risk_(own_risk_.get()),
      execution_(oms_, *gateway_) {
    reports_.reserve(64);
    seen_epoch_ = gateway_->link().epoch;
}

Pipeline::Pipeline(Strategy& strategy, RiskEngine& shared_risk, std::unique_ptr<OrderGateway> gateway)
    : strategy_(strategy),
      gateway_(gateway ? std::move(gateway) : throw std::invalid_argument("pipeline needs a gateway")),
      risk_(&shared_risk),
      execution_(oms_, *gateway_) {
    reports_.reserve(64);
    seen_epoch_ = gateway_->link().epoch;
}

RiskResult Pipeline::set_parent(Side side, Qty qty) {
    RiskResult why = RiskResult::Pass;
    const ParentId id = risk_->register_parent(side, qty, feed_.state().ts_ns, &why);
    parent_ = id != 0 ? id : kInvalidParent;
    return why;
}

void Pipeline::sync_risk(OrderId id) {
    if (id == 0 || id > reservations_.size()) return;
    if (const Order* o = oms_.find(id)) risk_->sync(reservations_[static_cast<std::size_t>(id - 1)], *o);
}

const char* to_string(LinkPhase p) {
    switch (p) {
        case LinkPhase::Live: return "live";
        case LinkPhase::Outage: return "outage";
        case LinkPhase::Reconciling: return "reconciling";
        case LinkPhase::Failed: return "failed";
    }
    return "?";
}

void Pipeline::set_journal(OrderJournal* journal) {
    journal_ = journal;
    execution_.set_journal(journal);
}

ReplayResult Pipeline::restore(const std::string& path, OrderJournal* journal) {
    if (oms_.order_count() != 0) throw std::logic_error("restore() needs a fresh pipeline");
    ReplayResult r = replay_journal(path, oms_);
    set_journal(journal);
    recovery_.restored_orders = r.new_orders;
    sent_ns_.assign(oms_.order_count(), 0);  // keeps sent_ns_[id - 1] aligned with new ids
    // Risk takes the rebuilt orders as they are: their fills count toward the position, and every
    // order still live keeps its reservation until the exchange says otherwise.
    reservations_.clear();
    for (OrderId id = 1; id <= oms_.order_count(); ++id) reservations_.push_back(risk_->adopt(*oms_.find(id), parent_, 0));
    if (oms_.open_orders() > 0) {
        // We were down for an unknown time: whatever was live may have filled or been cancelled.
        enter_outage();
        seen_epoch_ = 0;  // the gateway's current logon is "new" to us: reconcile against it
    }
    check_connection();
    return r;
}

void Pipeline::reserve(std::size_t max_orders) {
    // Up to 4 fills per order on average before the fill log grows: the touch model fills
    // each order once; the book can split a child across levels and ticks.
    oms_.reserve(max_orders, 4 * max_orders);
    // Reserved and pre-faulted (prefault.h), so the first write to each page does not happen
    // on the hot path.
    prefault(sent_ns_, max_orders);
    prefault(reservations_, max_orders);
    if (own_risk_) own_risk_->reserve(max_orders);
    prefault(reports_, 1'024);  // reports picked up in one go; more than this only grows the buffer once
}

void Pipeline::run(const std::vector<Tick>& ticks) {
    for (const Tick& t : ticks) on_tick(t);
}

// The hot path. With a latency recorder attached, each `now()` below is one
// clock read (~20 ns); without one, no clock is read at all.
void Pipeline::on_tick(const Tick& t, std::int64_t rx_ns) {
    LatencyRecorder* const lat = latency_;
    const auto now = [lat] { return lat ? mono_ns() : 0; };

    const std::int64_t entry = now();
    if (lat && rx_ns > 0) lat->record(Stage::MdToPipeline, entry - rx_ns);

    gateway_->on_market_tick(t);
    deliver_reports();

    const std::int64_t feed_start = now();
    if (!feed_.on_tick(t)) return;
    const std::int64_t feed_done = now();

    const MarketState& m = feed_.state();
    if (strategy_.manages_orders()) strategy_.manage(m, *this);  // Phase 7: cancel / reprice its orders
    const PositionView pos = oms_.view(m.last);
    const auto intent = strategy_.on_market(m, pos);
    const std::int64_t decided = now();
    if (lat) {
        lat->record(Stage::FeedHandler, feed_done - feed_start);
        lat->record(Stage::Strategy, decided - feed_done);
    }
    if (!intent) return;
    act_on(*intent, m, feed_.data_stale(), rx_ns > 0 ? rx_ns : entry, decided);
}

void Pipeline::on_decided(const Tick& t, const MarketState* m, bool stale, const OrderIntent* intent,
                          std::int64_t t0_ns) {
    gateway_->on_market_tick(t);
    deliver_reports();
    if (!m || !intent) return;
    act_on(*intent, *m, stale, t0_ns, latency_ ? mono_ns() : 0);
}

void Pipeline::act_on(const OrderIntent& intent, const MarketState& m, bool stale, std::int64_t t0_ns,
                      std::int64_t decided) {
    LatencyRecorder* const lat = latency_;
    const auto now = [lat] { return lat ? mono_ns() : 0; };
    ++intents_;
    if (phase_ != LinkPhase::Live) {  // nothing new while live orders may be uncertain
        ++held_intents_;
        return;
    }

    // Check and reserve in one call: the reservation exists before the order is sent.
    const bool was_killed = risk_->killed();
    const RiskDecision d = risk_->check_and_reserve(intent, parent_, m, stale, m.ts_ns);
    const bool pass = d.result == RiskResult::Pass;
    if (!pass) ++risk_refusals_;
    const std::int64_t checked = now();
    if (lat) lat->record(Stage::Risk, checked - decided);

    if (pass) {
        const OrderId id = execution_.send(intent, m.ts_ns);
        reservations_.push_back(d.id);  // indexed by order id, like sent_ns_
        const std::int64_t sent = now();
        sent_ns_.push_back(checked);  // indexed by order id; round trip starts when the order goes to Execution
        if (lat) {
            lat->record(send_stage_, sent - checked);
            lat->record(t2t_stage_, sent - t0_ns);
        }
        if (strategy_.manages_orders()) strategy_.on_sent(id, intent);  // before any report reaches the OMS
        deliver_reports();
    }
    if (!was_killed && risk_->killed()) kill_ts_ = m.ts_ns;
}

std::size_t Pipeline::settle(int timeout_ms) {
    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);

    deliver_reports();
    while (oms_.open_orders() > 0) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
        if (left <= 0 || !gateway_->wait_for_reports(static_cast<int>(left))) break;
        deliver_reports();
    }
    return oms_.open_orders();
}

void Pipeline::deliver_reports() {
    reports_.clear();
    gateway_->poll_reports(reports_);
    if (reports_.empty()) {
        check_connection();
        return;
    }

    // An order's first report (ACK, or REJECT) closes its round trip.
    if (latency_) {
        const std::int64_t received = mono_ns();
        for (const ExecReport& r : reports_) {
            if ((r.type != ExecType::Ack && r.type != ExecType::Reject) || r.order_id == 0 ||
                r.order_id > sent_ns_.size()) {
                continue;
            }
            latency_->record(Stage::OrderRoundTrip, received - sent_ns_[static_cast<std::size_t>(r.order_id - 1)]);
        }
    }
    for (const ExecReport& r : reports_) {
        if (journal_) journal_->report(r);  // write-ahead: journalled before it changes the OMS
        oms_.on_exec_report(r);
        sync_risk(r.order_id);  // risk follows the OMS: duplicates and anomalies change nothing
    }
    check_connection();  // reports read before a disconnect are applied first
}

void Pipeline::enter_outage() {
    if (journal_) journal_->uncertain();
    oms_.mark_all_uncertain();  // they may have filled, or not: we can no longer hear about it
    for (const OrderId id : oms_.uncertain_ids()) sync_risk(id);  // reservations kept at the worst case
    if (phase_ == LinkPhase::Live) {
        ++recovery_.outages;
        outage_start_ns_ = mono_ns();
    }
    phase_ = LinkPhase::Outage;
}

void Pipeline::start_reconcile() {
    phase_ = LinkPhase::Reconciling;
    reconcile_start_ns_ = mono_ns();
    for (const OrderId id : oms_.uncertain_ids()) {  // what the replay did not already settle
        gateway_->request_status(id);
        ++recovery_.status_requests;
    }
}

// The link state machine. Runs after every batch of reports, so a disconnect is noticed
// after the reports read before it were applied, and reconciliation starts only after the
// exchange's replay (which arrives before LogonAck) was applied.
void Pipeline::check_connection() {
    if (phase_ == LinkPhase::Failed) return;
    const LinkInfo l = gateway_->link();
    if (phase_ == LinkPhase::Live) {
        if (l.state == LinkState::Up) return;  // the common case: one virtual call
        enter_outage();
    }
    if (l.state == LinkState::Failed) {
        phase_ = LinkPhase::Failed;
        return;
    }
    if (l.state != LinkState::Up) {
        if (phase_ == LinkPhase::Reconciling) phase_ = LinkPhase::Outage;  // dropped again mid-way
        return;
    }
    if (phase_ == LinkPhase::Outage) {
        if (l.epoch == seen_epoch_) return;  // still the old logon (cannot happen once it dropped)
        seen_epoch_ = l.epoch;
        if (!l.resumed) {
            // A fresh exchange session cannot tell us what happened to our live orders.
            // Never guess, never resubmit: stop.
            phase_ = LinkPhase::Failed;
            return;
        }
        start_reconcile();
    }
    if (phase_ == LinkPhase::Reconciling && gateway_->status_pending() == 0) {
        if (oms_.uncertain_orders() > 0) {  // the exchange's answers did not settle every order
            phase_ = LinkPhase::Failed;
            return;
        }
        const std::int64_t now = mono_ns();
        recovery_.last_reconcile_ns = now - reconcile_start_ns_;
        recovery_.last_outage_ns = outage_start_ns_ ? now - outage_start_ns_ : 0;
        ++recovery_.reconciliations;
        phase_ = LinkPhase::Live;
    }
}

bool Pipeline::cancel(OrderId id) {
    check_connection();
    if (phase_ != LinkPhase::Live || !oms_.request_cancel(id)) return false;
    if (journal_) journal_->cancel(id);
    gateway_->cancel_order(id);
    deliver_reports();
    return true;
}

bool Pipeline::replace(OrderId id, Qty new_qty, Price new_px) {
    check_connection();
    const Order* o = oms_.find(id);
    if (phase_ != LinkPhase::Live || o == nullptr || !o->is_open()) return false;
    const MarketState& m = feed_.state();
    const ReservationId rid = id <= reservations_.size() ? reservations_[static_cast<std::size_t>(id - 1)] : 0;
    // Checks the new terms and reserves max(old, new) in one call.
    if (risk_->check_and_reserve_replace(rid, *o, new_qty, new_px, m, feed_.data_stale(), m.ts_ns) !=
        RiskResult::Pass) {
        return false;
    }
    if (!oms_.request_replace(id, new_qty, new_px)) {
        sync_risk(id);  // the OMS refused: back to what it holds
        return false;
    }
    sync_risk(id);
    if (journal_) journal_->replace(id, new_qty, new_px);
    gateway_->replace_order(id, new_qty, new_px);
    deliver_reports();
    return true;
}

}  // namespace oms
