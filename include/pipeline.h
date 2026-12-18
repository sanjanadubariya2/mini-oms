#pragma once

// The five boxes wired together, one tick at a time:
//
//   Exchange sees the tick (may fill resting orders) -> reports go to OMS
//   Feed Handler normalizes it -> Strategy decides -> Risk checks
//   -> Execution sends to Exchange -> ACK/FILL reports go to OMS
//
// Phase 4/5 moves the exchange into its own process; this class is where the
// in-process exchange gets swapped for a UDP feed and a TCP order gateway.

#include "exchange_sim.h"
#include "execution.h"
#include "feed_handler.h"
#include "oms.h"
#include "risk.h"
#include "strategy.h"
#include "types.h"

#include <vector>

namespace oms {

class Pipeline {
public:
    Pipeline(Strategy& strategy, RiskLimits limits);
    Pipeline(const Pipeline&) = delete;             // Execution holds references
    Pipeline& operator=(const Pipeline&) = delete;  // into this object

    void on_tick(const Tick& t);
    void run(const std::vector<Tick>& ticks);

    const FeedHandler& feed() const { return feed_; }
    const RiskGate& risk() const { return risk_; }
    const OMS& oms() const { return oms_; }
    const ExchangeSim& exchange() const { return exchange_; }

    std::uint64_t intents() const { return intents_; }
    TimestampNs kill_ts() const { return kill_ts_; }  // 0 if the kill switch never tripped

private:
    void deliver_reports();

    Strategy&   strategy_;
    ExchangeSim exchange_;
    FeedHandler feed_;
    RiskGate    risk_;
    OMS         oms_;
    Execution   execution_;  // declared after oms_ and exchange_: it refers to them

    std::uint64_t intents_ = 0;
    TimestampNs   kill_ts_ = 0;
};

}  // namespace oms
