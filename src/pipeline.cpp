#include "pipeline.h"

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

void Pipeline::run(const std::vector<Tick>& ticks) {
    for (const Tick& t : ticks) on_tick(t);
}

void Pipeline::on_tick(const Tick& t) {
    gateway_->on_market_tick(t);
    deliver_reports();

    if (!feed_.on_tick(t)) return;
    const MarketState& m = feed_.state();
    const PositionView pos = oms_.view(m.last);

    const auto intent = strategy_.on_market(m, pos);
    if (!intent) return;
    ++intents_;

    const bool was_killed = risk_.killed();
    if (risk_.check(*intent, m, pos) == RiskResult::Pass) {
        execution_.send(*intent, m.ts_ns);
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
    for (const ExecReport& r : reports_) oms_.on_exec_report(r);
}

}  // namespace oms
