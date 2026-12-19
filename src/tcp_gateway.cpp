#include "tcp_gateway.h"

#include <stdexcept>

namespace oms {

TcpOrderGateway::TcpOrderGateway(const std::string& host, std::uint16_t port)
    : socket_(TcpSocket::connect(host, port)) {}

void TcpOrderGateway::send_order(const Order& order) {
    if (closed_) throw std::runtime_error("exchange closed the order connection");
    const NewOrderMsg m = encode_new_order(order);
    socket_.send_all(&m, sizeof m);
}

void TcpOrderGateway::cancel_order(OrderId id) {
    if (closed_) throw std::runtime_error("exchange closed the order connection");
    const CancelRequestMsg m = encode_cancel_request(id);
    socket_.send_all(&m, sizeof m);
}

void TcpOrderGateway::replace_order(OrderId id, Qty new_qty, Price new_px) {
    if (closed_) throw std::runtime_error("exchange closed the order connection");
    const ReplaceRequestMsg m = encode_replace_request(ReplaceRequest{id, new_qty, new_px});
    socket_.send_all(&m, sizeof m);
}

void TcpOrderGateway::poll_reports(std::vector<ExecReport>& out) {
    unsigned char buf[4'096];
    while (!closed_) {
        const long n = socket_.try_read(buf, sizeof buf);
        if (n == 0) break;
        if (n < 0) {
            closed_ = true;
            break;
        }
        decoder_.feed(buf, static_cast<std::size_t>(n));
    }
    while (const auto m = decoder_.next()) {
        if (m->type != OeType::ExecReport && m->type != OeType::CancelReject) throw std::runtime_error("exchange sent an unexpected message type");
        out.push_back(decode_exec_report(*m));
    }
}

bool TcpOrderGateway::wait_for_reports(int timeout_ms) {
    if (closed_) return false;
    socket_.wait_readable(timeout_ms);
    return true;
}

}  // namespace oms
