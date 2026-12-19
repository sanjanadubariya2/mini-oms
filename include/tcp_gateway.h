#pragma once

// mini_oms side of order entry: an OrderGateway that sends orders to the
// exchange process over one TCP connection (one trading session) and reads
// its execution reports back.

#include "gateway.h"
#include "order_protocol.h"
#include "tcp.h"
#include "types.h"

#include <cstdint>
#include <string>
#include <vector>

namespace oms {

class TcpOrderGateway final : public OrderGateway {
public:
    // Connects immediately. Throws std::system_error if the exchange isn't there.
    TcpOrderGateway(const std::string& host, std::uint16_t port);

    void send_order(const Order& order) override;
    void cancel_order(OrderId id) override;
    void replace_order(OrderId id, Qty new_qty, Price new_px) override;
    bool connected() const override { return !closed_; }
    void poll_reports(std::vector<ExecReport>& out) override;
    bool wait_for_reports(int timeout_ms) override;
    int fd() const override { return closed_ ? -1 : socket_.fd(); }

    bool disconnected() const { return closed_; }

private:
    TcpSocket     socket_;
    StreamDecoder decoder_;
    bool          closed_ = false;
};

}  // namespace oms
