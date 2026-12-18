#pragma once

// The five boxes wired together, one tick at a time:
//
//   gateway sees the tick (in-process sim may fill resting orders)
//   -> reports that have arrived go to the OMS
//   -> Feed Handler normalizes the tick -> Strategy decides -> Risk checks
//   -> Execution sends through the gateway -> reports go to the OMS
//
// The gateway is either an in-process ExchangeSim (reports are immediate) or
// a TCP connection to the exchange process (reports arrive later, and are
// picked up on following ticks or by settle()).

#include "execution.h"
#include "feed_handler.h"
#include "gateway.h"
#include "oms.h"
#include "risk.h"
#include "strategy.h"
#include "types.h"

#include <memory>
#include <vector>

namespace oms {

class Pipeline {
public:
    // Orders fill in-process against an ExchangeSim that sees the same ticks.
    Pipeline(Strategy& strategy, RiskLimits limits);
    // Orders go through `gateway`, e.g. a TcpOrderGateway.
    Pipeline(Strategy& strategy, RiskLimits limits, std::unique_ptr<OrderGateway> gateway);

    Pipeline(const Pipeline&) = delete;             // Execution holds references
    Pipeline& operator=(const Pipeline&) = delete;  // into this object

    void on_tick(const Tick& t);
    void run(const std::vector<Tick>& ticks);

    // Waits up to timeout_ms for every open order to be resolved (filled or
    // rejected). Returns how many are still open. Instant in-process.
    std::size_t settle(int timeout_ms);

    const FeedHandler& feed() const { return feed_; }
    const RiskGate& risk() const { return risk_; }
    const OMS& oms() const { return oms_; }

    std::uint64_t intents() const { return intents_; }
    TimestampNs kill_ts() const { return kill_ts_; }  // 0 if the kill switch never tripped

private:
    void deliver_reports();

    Strategy&                     strategy_;
    std::unique_ptr<OrderGateway> gateway_;
    FeedHandler                   feed_;
    RiskGate                      risk_;
    OMS                           oms_;
    Execution                     execution_;  // declared after oms_ and gateway_: it refers to them
    std::vector<ExecReport>       reports_;    // reused buffer

    std::uint64_t intents_ = 0;
    TimestampNs   kill_ts_ = 0;
};

}  // namespace oms
