#include "pipeline.h"
#include "prefault.h"

#include "exchange_sim.h"

#include <chrono>
#include <stdexcept>
#include <utility>

namespace oms {

Pipeline::Pipeline(Strategy& strategy, RiskLimits limits)
    : Pipeline(strategy, limits, std::make_unique<ExchangeSim>()) {}

Pipeline::Pipeline(Strategy& strategy, RiskLimits limits, std::unique_ptr<OrderGateway> gateway)
    : strategy_(strategy),
      gateway_(gateway ? std::move(gateway) : throw std::invalid_argument("pipeline needs a gateway")),
      risk_(limits),
      execution_(oms_, *gateway_) {
    reports_.reserve(64);
}

void Pipeline::reserve(std::size_t max_orders) {
    // Up to 4 fills per order on average before the fill log grows: the touch model fills
    // each order once; the book can split a child across levels and ticks.
    oms_.reserve(max_orders, 4 * max_orders);
    // Reserved and pre-faulted (prefault.h), so the first write to each page does not happen
    // on the hot path.
    prefault(sent_ns_, max_orders);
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
    const PositionView pos = oms_.view(m.last);
    const auto intent = strategy_.on_market(m, pos);
    const std::int64_t decided = now();
    if (lat) {
        lat->record(Stage::FeedHandler, feed_done - feed_start);
        lat->record(Stage::Strategy, decided - feed_done);
    }
    if (!intent) return;
    ++intents_;
    if (disconnected_) return;  // nowhere to send it, and live orders are uncertain

    const bool was_killed = risk_.killed();
    const bool pass = risk_.check(*intent, m, pos) == RiskResult::Pass;
    const std::int64_t checked = now();
    if (lat) lat->record(Stage::Risk, checked - decided);

    if (pass) {
        execution_.send(*intent, m.ts_ns);
        const std::int64_t sent = now();
        sent_ns_.push_back(checked);  // indexed by order id; round trip starts when the order goes to Execution
        if (lat) {
            lat->record(Stage::Send, sent - checked);
            lat->record(Stage::TickToTrade, sent - (rx_ns > 0 ? rx_ns : entry));
        }
        deliver_reports();
    }
    if (!was_killed && risk_.killed()) kill_ts_ = m.ts_ns;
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
    for (const ExecReport& r : reports_) oms_.on_exec_report(r);
    check_connection();  // reports read before a disconnect are applied first
}

void Pipeline::check_connection() {
    if (disconnected_ || gateway_->connected()) return;
    disconnected_ = true;
    oms_.mark_all_uncertain();  // they may have filled, or not: we can no longer hear about it
}

bool Pipeline::cancel(OrderId id) {
    check_connection();
    if (disconnected_ || !oms_.request_cancel(id)) return false;
    gateway_->cancel_order(id);
    deliver_reports();
    return true;
}

bool Pipeline::replace(OrderId id, Qty new_qty, Price new_px) {
    check_connection();
    const Order* o = oms_.find(id);
    if (disconnected_ || o == nullptr || !o->is_open()) return false;
    const MarketState& m = feed_.state();
    if (risk_.check_replace(*o, new_qty, new_px, m, oms_.view(m.last)) != RiskResult::Pass) return false;
    if (!oms_.request_replace(id, new_qty, new_px)) return false;
    gateway_->replace_order(id, new_qty, new_px);
    deliver_reports();
    return true;
}

}  // namespace oms
