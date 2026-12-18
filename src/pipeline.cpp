#include "pipeline.h"

namespace oms {

Pipeline::Pipeline(Strategy& strategy, RiskLimits limits)
    : strategy_(strategy), risk_(limits), execution_(oms_, exchange_) {}

void Pipeline::run(const std::vector<Tick>& ticks) {
    for (const Tick& t : ticks) on_tick(t);
}

void Pipeline::on_tick(const Tick& t) {
    exchange_.on_tick(t);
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

void Pipeline::deliver_reports() {
    for (const ExecReport& r : exchange_.take_reports()) oms_.on_exec_report(r);
}

}  // namespace oms
