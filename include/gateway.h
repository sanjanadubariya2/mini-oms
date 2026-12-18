#pragma once

#include "types.h"

#include <vector>

namespace oms {

// The pipeline's connection to an exchange: orders out, execution reports back.
//
//   ExchangeSim      in-process: reports exist the moment the order is sent.
//   TcpOrderGateway  Phase 5: orders go to the exchange process over TCP and
//                    reports come back whenever the exchange sends them.
//
// Execution and the OMS work the same with either.
class OrderGateway {
public:
    virtual ~OrderGateway() = default;

    virtual void send_order(const Order& order) = 0;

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
