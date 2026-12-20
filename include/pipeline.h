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
#include <string>
#include <vector>

namespace oms {

class OrderJournal;
struct ReplayResult;

// Where the pipeline stands with its order link (Phase 3):
//   Live         trading.
//   Outage       the link dropped: every live order became UNCERTAIN; nothing is sent, and
//                nothing is resent, while the gateway reconnects.
//   Reconciling  logged on again and the exchange replayed what was missed; a STATUS request
//                is out for every order still UNCERTAIN. Still nothing new is sent.
//   Failed       halted for good: the session could not be resumed (the exchange restarted,
//                or does not know us), the gateway gave up reconnecting, or an order is still
//                uncertain after every status answer. An operator has to look.
enum class LinkPhase : std::uint8_t { Live, Outage, Reconciling, Failed };
const char* to_string(LinkPhase p);

struct RecoveryStats {
    std::uint64_t outages            = 0;
    std::uint64_t reconciliations    = 0;  // completed: back to Live
    std::uint64_t status_requests    = 0;
    std::uint64_t restored_orders    = 0;  // from the journal
    std::int64_t  last_outage_ns     = 0;  // link down -> back to Live (0 if never)
    std::int64_t  last_reconcile_ns  = 0;  // logged on again -> back to Live
};

class Pipeline final : public OrderControl {
public:
    // Orders fill in-process against an ExchangeSim that sees the same ticks.
    Pipeline(Strategy& strategy, RiskLimits limits);
    // Orders go through `gateway`, e.g. a TcpOrderGateway.
    Pipeline(Strategy& strategy, RiskLimits limits, std::unique_ptr<OrderGateway> gateway);
    // Phase 4: one account shared with other pipelines (same thread). The engine must outlive
    // this pipeline; whoever owns it calls its reserve().
    Pipeline(Strategy& strategy, RiskEngine& shared_risk, std::unique_ptr<OrderGateway> gateway);

    Pipeline(const Pipeline&) = delete;             // Execution holds references
    Pipeline& operator=(const Pipeline&) = delete;  // into this object

    // Space for this many orders, allocated and pre-faulted, so the hot path neither allocates
    // nor page-faults. Call before the first tick.
    void reserve(std::size_t max_orders);

    // Phase 4: every intent is a child of this parent order (e.g. the day's 5,000-share TWAP), and
    // risk refuses a child that would take filled + working past it. Call before the first tick.
    // If risk refuses the parent itself, every later intent is refused (ParentUnknown).
    RiskResult set_parent(Side side, Qty qty);
    ParentId parent() const { return parent_; }

    // Times every stage into `recorder` (nullptr = no timing, no clock reads).
    void set_latency_recorder(LatencyRecorder* recorder) { latency_ = recorder; }

    // rx_ns: when the tick was read off the network (mono_ns), 0 if unknown.
    void on_tick(const Tick& t, std::int64_t rx_ns = 0);
    // Phase 5, multithreaded mode: the feed handler and the strategy ran on other threads; this
    // is the rest of on_tick (gateway sees the tick, reports, risk, execution). m: the feed
    // handler's state, nullptr if it dropped the tick. intent: the strategy's decision (nullptr =
    // none). stale: the feed's stale flag. t0_ns: where tick-to-trade starts (packet read).
    // This pipeline's own FeedHandler and Strategy are not used.
    void on_decided(const Tick& t, const MarketState* m, bool stale, const OrderIntent* intent, std::int64_t t0_ns);
    // Multithreaded mode: the gateway is a queue to the gateway thread, so "send" here ends when
    // the order is queued. Records those times under these stages instead of Send / TickToTrade.
    void set_send_stages(Stage send, Stage tick_to_send) {
        send_stage_ = send;
        t2t_stage_ = tick_to_send;
    }
    void run(const std::vector<Tick>& ticks);

    // Cancel / replace a live order (Phase 2). False if the OMS refuses (not live, another
    // request already pending, gateway gone) or, for replace, risk rejects the new terms.
    // The answer comes back later as reports.
    bool cancel(OrderId id) override;
    bool replace(OrderId id, Qty new_qty, Price new_px) override;
    const Order* order(OrderId id) const override { return oms_.find(id); }  // Phase 7, OrderControl

    // Not Live: the link is down, reconciling, or failed. Nothing new is sent.
    bool disconnected() const { return phase_ != LinkPhase::Live; }
    LinkPhase phase() const { return phase_; }
    const RecoveryStats& recovery() const { return recovery_; }

    // Phase 3. Journal everything that changes the OMS (journal.h). nullptr = no journal.
    void set_journal(OrderJournal* journal);
    // After a restart: rebuild the OMS from the journal at `path`, then treat every order
    // still live as UNCERTAIN until reconciled with the exchange. Call before the first tick,
    // with the gateway already logged on with resume point result.max_exec_id. `journal`
    // (opened on the same file) receives the records written from here on.
    ReplayResult restore(const std::string& path, OrderJournal* journal);

    // Hands every report that has arrived to the OMS. Never blocks.
    void poll_reports() { deliver_reports(); }
    int order_fd() const { return gateway_->fd(); }

    // Waits up to timeout_ms for every open order to be resolved (filled or
    // rejected). Returns how many are still open. Instant in-process.
    std::size_t settle(int timeout_ms);

    const FeedHandler& feed() const { return feed_; }
    // The market-data feed cannot vouch for its data (FeedRecovery is Stale): no trading.
    void set_market_stale(bool stale) { feed_.set_data_stale(stale); }
    const RiskEngine& risk() const { return *risk_; }
    RiskEngine& risk() { return *risk_; }
    const OMS& oms() const { return oms_; }

    std::uint64_t intents() const { return intents_; }
    // Of those: refused by risk, and held back unsent because the order link was not Live (B13:
    // before Phase 4 the second kind was reported as risk rejects).
    std::uint64_t risk_refusals() const { return risk_refusals_; }
    std::uint64_t held_intents() const { return held_intents_; }
    TimestampNs kill_ts() const { return kill_ts_; }  // 0 if the kill switch never tripped

private:
    void deliver_reports();
    // Intent -> risk -> execution, shared by on_tick and on_decided. decided_ns: when the
    // strategy finished (latency only).
    void act_on(const OrderIntent& intent, const MarketState& m, bool stale, std::int64_t t0_ns, std::int64_t decided_ns);
    void sync_risk(OrderId id);  // hands the OMS's view of order `id` to risk
    void check_connection();
    void enter_outage();
    void start_reconcile();

    Strategy&                     strategy_;
    std::unique_ptr<OrderGateway> gateway_;
    FeedHandler                   feed_;
    std::unique_ptr<RiskEngine>   own_risk_;  // null when the account is shared
    RiskEngine*                   risk_;
    OMS                           oms_;
    Execution                     execution_;  // declared after oms_ and gateway_: it refers to them
    std::vector<ExecReport>       reports_;    // reused buffer
    std::vector<ReservationId>    reservations_;  // reservations_[id - 1]: order id's risk reservation
    ParentId                      parent_ = 0;

    LatencyRecorder*          latency_ = nullptr;
    Stage                     send_stage_ = Stage::Send;
    Stage                     t2t_stage_ = Stage::TickToTrade;
    std::vector<std::int64_t> sent_ns_;  // sent_ns_[id - 1]: when order id went to Execution

    std::uint64_t intents_ = 0;
    std::uint64_t risk_refusals_ = 0;
    std::uint64_t held_intents_ = 0;
    TimestampNs   kill_ts_ = 0;
    LinkPhase     phase_ = LinkPhase::Live;
    std::uint64_t seen_epoch_ = 0;   // the gateway link epoch we last reconciled against
    std::int64_t  outage_start_ns_ = 0;
    std::int64_t  reconcile_start_ns_ = 0;
    RecoveryStats recovery_;
    OrderJournal* journal_ = nullptr;
};

}  // namespace oms
