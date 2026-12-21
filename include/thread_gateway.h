#pragma once
// The OMS thread <-> gateway thread link of the multithreaded mode (upgrade Phase 5).
//
//   OMS thread                                   gateway thread
//   Pipeline -> QueuedGateway --GatewayCmd-->    GatewayHost -> real OrderGateway
//                (one per pipeline)  SPSC ring                (ExchangeSim, BookGateway,
//   GatewayPort <--GatewayEvent--                             TcpOrderGateway)
//   (one per OMS thread)              SPSC ring
//
// The real gateways (sockets, heartbeats, reconnects, the in-process matching engine) live
// only on the gateway thread. The OMS thread sees each one through a QueuedGateway: commands
// go out as messages, reports and link changes come back as messages, and the QueuedGateway
// keeps a mirror of the link state, updated in the same order as the reports, so the
// Pipeline's Phase 3 reconnect and reconciliation logic runs unchanged.
//
// The two rings form a cycle (OMS waits for room in the command ring while the gateway thread
// waits for room in the event ring): a deadlock if both sides just waited. The OMS side breaks
// it: while it waits for room it keeps draining events into per-pipeline inboxes (the
// "stash"), so the gateway thread can always make progress. Nothing is dropped; the inboxes
// grow (allocate) only in that saturated case.
#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <vector>

#include "gateway.h"
#include "latency.h"
#include "session.h"  // GatewayFactory
#include "spsc_ring.h"
#include "threading.h"
#include "types.h"

namespace oms {

inline constexpr std::size_t kMaxSlots = 2;  // pipelines alive at once (TWAP + VWAP)

struct GatewayCmd {
    enum class Kind : std::uint8_t { Open, Close, Reserve, MarketTick, NewOrder, Cancel, Replace, Status, Marker, Stop };
    Kind          kind = Kind::Stop;
    std::uint8_t  slot = 0;
    std::uint32_t gen = 0;       // which day's pipeline in this slot
    Tick          tick{};        // MarketTick
    Order         order{};       // NewOrder
    OrderId       id = 0;        // Cancel / Replace / Status
    Qty           qty = 0;       // Replace
    Price         px = 0;        // Replace
    std::uint64_t n = 0;         // Reserve: orders; Marker: tick number
    std::int64_t  t0_ns = 0;     // NewOrder: where tick-to-trade starts
    std::int64_t  pushed_ns = 0;
};

struct GatewayEvent {
    enum class Kind : std::uint8_t { Report, Link, MarkerAck };
    Kind          kind = Kind::Report;
    std::uint8_t  slot = 0;
    std::uint32_t gen = 0;
    ExecReport    report{};
    LinkInfo      link{};
    std::uint64_t status_pending = 0;  // the real gateway's count
    std::uint64_t status_seen = 0;     // Status commands it had processed when it counted
    std::uint64_t marker = 0;
    std::int64_t  pushed_ns = 0;
};

// State both threads see. Everything else belongs to one thread.
struct GatewayLink {
    GatewayLink(std::size_t capacity, WaitPolicy wait, std::atomic<bool>& abort_flag)
        : commands(capacity), events(capacity), policy(wait), abort(abort_flag) {}
    SpscRing<GatewayCmd>   commands;  // OMS -> gateway
    SpscRing<GatewayEvent> events;    // gateway -> OMS
    Doorbell               gateway_bell;
    Doorbell*              oms_bell = nullptr;  // the OMS thread's doorbell (it has other inputs too)
    WaitPolicy             policy;
    std::atomic<bool>&     abort;
    // Commands the gateway thread has finished for each slot, published after the events they
    // caused were pushed: done == sent and an empty inbox means nothing more is coming.
    // Each value carries its slot generation (done_word): a slot is reused every day, and the
    // gateway thread can lag a day behind, so a bare count from yesterday's pipeline could
    // equal today's sent count and end today's settle early (B20).
    std::array<std::atomic<std::uint64_t>, kMaxSlots> done{};
};

// The published form of link.done: generation in the high 32 bits, commands done in the low 32
// (at most 2^32 - 1 commands per slot per day; a day here is a few thousand).
inline constexpr std::uint64_t done_word(std::uint32_t gen, std::uint64_t count) {
    return (static_cast<std::uint64_t>(gen) << 32) | (count & 0xffff'ffffu);
}

// ---- OMS side ---------------------------------------------------------------------------

class GatewayPort {
public:
    explicit GatewayPort(GatewayLink& link);

    // Moves every waiting event into its slot's inbox. Stops early after a MarkerAck (so the
    // caller can apply everything before it first). True if anything was taken.
    bool pump();
    // Lockstep: the newest marker acknowledged, and whether pump() just took one.
    std::uint64_t last_marker() const { return last_marker_; }
    bool take_marker_flag() {
        const bool f = marker_flag_;
        marker_flag_ = false;
        return f;
    }

    // Queues a command; while the ring is full, keeps pumping events (the cycle breaker).
    void push(GatewayCmd c);

    void open_slot(std::size_t slot, std::uint32_t gen);   // sends Open
    void close_slot(std::size_t slot);                     // sends Close; later events for it are counted, not applied
    void set_t0(std::int64_t t0_ns) { t0_ns_ = t0_ns; }
    std::int64_t t0() const { return t0_ns_; }
    void set_latency(LatencyRecorder* r) { latency_ = r; }

    // Inbox access for QueuedGateway.
    std::vector<GatewayEvent>& inbox(std::size_t slot) { return inbox_[slot]; }
    std::size_t& inbox_head(std::size_t slot) { return head_[slot]; }
    bool inbox_empty(std::size_t slot) const { return head_[slot] >= inbox_[slot].size(); }
    GatewayLink& link() { return link_; }

    std::uint64_t stashed() const { return stashed_; }          // events pumped while waiting for room
    std::uint64_t late_events() const { return late_events_; }  // for a slot already closed (counted, not applied)

private:
    GatewayLink&                                      link_;
    std::array<std::vector<GatewayEvent>, kMaxSlots>  inbox_;
    std::array<std::size_t, kMaxSlots>                head_{};
    std::array<std::uint32_t, kMaxSlots>              gen_{};
    std::array<bool, kMaxSlots>                       open_{};
    std::uint64_t    last_marker_ = 0;
    bool             marker_flag_ = false;
    std::int64_t     t0_ns_ = 0;
    LatencyRecorder* latency_ = nullptr;
    std::uint64_t    stashed_ = 0;
    std::uint64_t    late_events_ = 0;
};

// One pipeline's gateway, as the OMS thread sees it.
class QueuedGateway final : public OrderGateway {
public:
    // remote: the real gateway is a TCP session (reports may come at any time; link state
    // matters). Otherwise it is in-process: every report is caused by a command.
    QueuedGateway(GatewayPort& port, std::size_t slot, std::uint32_t gen, bool remote);

    void send_order(const Order& order) override;
    void cancel_order(OrderId id) override;
    void replace_order(OrderId id, Qty new_qty, Price new_px) override;
    void reserve(std::size_t orders) override;
    LinkInfo link() const override { return link_; }
    void request_status(OrderId id) override;
    std::size_t status_pending() const override;
    void poll_reports(std::vector<ExecReport>& out) override;
    bool wait_for_reports(int timeout_ms) override;
    void on_market_tick(const Tick& t) override;
    int fd() const override { return -1; }

private:
    void push(GatewayCmd c);
    GatewayPort&  port_;
    std::size_t   slot_;
    std::uint32_t gen_;
    bool          remote_;
    LinkInfo      link_{};                 // mirror, as of the last event applied
    std::uint64_t status_pending_g_ = 0;   // the real gateway's count, as of the last Link event
    std::uint64_t status_seen_g_ = 0;
    std::uint64_t status_sent_ = 0;        // Status commands sent from here
    std::uint64_t sent_ = 0;               // commands sent from here (compared with link.done)
    std::vector<pollfd> fds_;
};

// ---- gateway side -----------------------------------------------------------------------

class GatewayHost {
public:
    // factory: makes each real gateway; empty = an in-process ExchangeSim.
    GatewayHost(GatewayLink& link, GatewayFactory factory, bool remote);
    // The gateway thread's loop: until a Stop command (or abort).
    void run();
    void set_latency(LatencyRecorder* r) { latency_ = r; }
    std::uint64_t orders_sent() const { return orders_; }

private:
    void apply(const GatewayCmd& c);
    void drain_slot(std::size_t slot);          // reports and link changes -> events
    void emit(GatewayEvent e);
    GatewayLink&    link_;
    GatewayFactory  factory_;
    bool            remote_;
    std::array<std::unique_ptr<OrderGateway>, kMaxSlots> gw_;
    std::array<std::uint32_t, kMaxSlots> gen_{};
    std::array<LinkInfo, kMaxSlots>      last_link_{};
    std::array<std::uint64_t, kMaxSlots> last_pending_{};
    std::array<std::uint64_t, kMaxSlots> status_seen_{};
    std::array<std::uint64_t, kMaxSlots> done_{};
    std::vector<ExecReport> reports_;
    std::vector<pollfd>     fds_;
    LatencyRecorder*        latency_ = nullptr;
    std::uint64_t           orders_ = 0;
};

}  // namespace oms
