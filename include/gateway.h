#pragma once

#include "types.h"

#include <cstddef>
#include <cstdint>

#include <vector>

namespace oms {

// The pipeline's connection to an exchange: orders out, execution reports back.
//
//   ExchangeSim      in-process: reports exist the moment the order is sent.
//   TcpOrderGateway  Phase 5: orders go to the exchange process over TCP and
//                    reports come back whenever the exchange sends them.
//
// Execution and the OMS work the same with either.
enum class LinkState : std::uint8_t { Up, Down, Failed };
struct LinkInfo {
    LinkState     state   = LinkState::Up;
    std::uint64_t epoch   = 0;
    bool          resumed = true;
};
inline const char* to_string(LinkState s) {
    return s == LinkState::Up ? "up" : s == LinkState::Down ? "down" : "failed";
}

class OrderGateway {
public:
    virtual ~OrderGateway() = default;

    virtual void send_order(const Order& order) = 0;
    // Requests for a live order. The OMS has already moved it to PENDING_CANCEL /
    // PENDING_REPLACE; the answer arrives as reports (CANCELLED / REPLACED / CANCEL_REJECT).
    virtual void cancel_order(OrderId id) = 0;
    virtual void replace_order(OrderId id, Qty new_qty, Price new_px) = 0;
    // Room for this many orders, so the hot path does not allocate. Optional.
    virtual void reserve(std::size_t /*orders*/) {}
    // The order link (Phase 3). Up: orders can go out. Down: lost, reconnecting. Failed: gave up.
    // epoch changes on every successful (re)logon; resumed says whether the last logon re-attached
    // the same exchange session (every missed report replayed) or not (e.g. the exchange
    // restarted), in which case live orders cannot be reconciled. In-process gateways are always Up.
    virtual LinkInfo link() const { return LinkInfo{}; }
    bool connected() const { return link().state == LinkState::Up; }
    // Reconciliation: ask the exchange for an order's current state (answered by a STATUS report).
    virtual void request_status(OrderId /*id*/) {}
    virtual std::size_t status_pending() const { return 0; }  // requests not answered yet
    // Timers: heartbeats, liveness, reconnect. Called from poll_reports; also callable on its own.
    virtual void service() {}

    // Appends every report that has arrived since the last call. Never blocks.
    virtual void poll_reports(std::vector<ExecReport>& out) = 0;

    // Blocks up to timeout_ms for more reports. Returns false if waiting is
    // pointless: nothing more can arrive (in-process, or disconnected).
    virtual bool wait_for_reports(int timeout_ms) = 0;

    // A new tick of market data. Only an in-process simulator needs it; a
    // remote exchange runs its own market.
    virtual void on_market_tick(const Tick& /*t*/) {}

    // File descriptor that becomes readable when reports arrive, so an event
    // loop can watch it. -1 if there is none (in-process).
    virtual int fd() const { return -1; }
};

}  // namespace oms
