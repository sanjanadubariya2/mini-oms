#pragma once

// The five boxes wired together, one tick at a time:
//
//   gateway sees the tick (in-process sim may fill resting orders)
//   -> reports that have arrived go to the OMS
//   -> Feed Handler normalizes the tick -> Strategy decides -> Risk checks
//   -> Execution sends through the gateway -> reports go to the OMS
//
// The gateway is either an in-process ExchangeSim (reports are immediate) or
// a TCP connection to the exchange process (reports arrive later: an event
// loop watching order_fd() calls poll_reports(), or settle() waits for them).

#include "execution.h"
#include "feed_handler.h"
#include "gateway.h"
#include "latency.h"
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

    // Space for this many orders, allocated and pre-faulted, so the hot path neither allocates
    // nor page-faults. Call before the first tick.
    void reserve(std::size_t max_orders);

    // Times every stage into `recorder` (nullptr = no timing, no clock reads).
    void set_latency_recorder(LatencyRecorder* recorder) { latency_ = recorder; }

    // rx_ns: when the tick was read off the network (mono_ns), 0 if unknown.
    void on_tick(const Tick& t, std::int64_t rx_ns = 0);
    void run(const std::vector<Tick>& ticks);

    // Cancel / replace a live order (Phase 2). False if the OMS refuses (not live, another
    // request already pending, gateway gone) or, for replace, risk rejects the new terms.
    // The answer comes back later as reports.
    bool cancel(OrderId id);
    bool replace(OrderId id, Qty new_qty, Price new_px);

    // True once the order connection has dropped: every live order became UNCERTAIN and
    // nothing more is sent (Phase 3 adds reconnect and reconciliation).
    bool disconnected() const { return disconnected_; }

    // Hands every report that has arrived to the OMS. Never blocks.
    void poll_reports() { deliver_reports(); }
    int order_fd() const { return gateway_->fd(); }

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
    void check_connection();

    Strategy&                     strategy_;
    std::unique_ptr<OrderGateway> gateway_;
    FeedHandler                   feed_;
    RiskGate                      risk_;
    OMS                           oms_;
    Execution                     execution_;  // declared after oms_ and gateway_: it refers to them
    std::vector<ExecReport>       reports_;    // reused buffer

    LatencyRecorder*          latency_ = nullptr;
    std::vector<std::int64_t> sent_ns_;  // sent_ns_[id - 1]: when order id went to Execution

    std::uint64_t intents_ = 0;
    TimestampNs   kill_ts_ = 0;
    bool          disconnected_ = false;
};

}  // namespace oms
