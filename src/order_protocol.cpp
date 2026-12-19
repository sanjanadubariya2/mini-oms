#include "order_protocol.h"

#include <cstring>
#include <stdexcept>
#include <string>

namespace oms {
namespace {

template <typename Msg>
OeHeader header(OeType type) {
    return OeHeader{static_cast<std::uint16_t>(sizeof(Msg)), type, kOeVersion};
}

template <typename Msg>
Msg copy_out(const MsgView& m, OeType expected) {
    if (m.type != expected || m.len != sizeof(Msg)) {
        throw std::runtime_error("message type " + std::to_string(static_cast<int>(m.type)) + " with length " +
                                 std::to_string(m.len) + " is not the expected one");
    }
    Msg msg;
    std::memcpy(&msg, m.data, sizeof msg);
    return msg;
}

}  // namespace

NewOrderMsg encode_new_order(const Order& o) {
    NewOrderMsg m{};
    m.hdr = header<NewOrderMsg>(OeType::NewOrder);
    m.cl_ord_id = o.id;
    m.side = o.side;
    m.ord_type = o.type;
    m.qty = o.qty;
    m.limit_px = o.limit_px;
    m.tif = o.tif;
    return m;
}

ExecReportMsg encode_exec_report(const ExecReport& r) {
    ExecReportMsg m{};
    m.hdr = header<ExecReportMsg>(OeType::ExecReport);
    m.exec_type = r.type;
    m.cl_ord_id = r.order_id;
    m.last_qty = r.last_qty;
    m.last_px = r.last_px;
    m.ts_ns = r.ts_ns;
    m.leaves_qty = r.leaves_qty;
    m.reason = r.reason;
    return m;
}

Order decode_new_order(const MsgView& v) {
    const NewOrderMsg m = copy_out<NewOrderMsg>(v, OeType::NewOrder);
    if (m.side != Side::Buy && m.side != Side::Sell) throw std::runtime_error("bad side");
    if (m.ord_type != OrderType::Market && m.ord_type != OrderType::Limit) throw std::runtime_error("bad order type");
    if (m.tif != TimeInForce::Day && m.tif != TimeInForce::Ioc && m.tif != TimeInForce::Fok) {
        throw std::runtime_error("bad time in force");
    }
    Order o;
    o.id = m.cl_ord_id;
    o.side = m.side;
    o.type = m.ord_type;
    o.qty = m.qty;
    o.limit_px = m.limit_px;
    o.tif = m.tif;
    return o;
}

ExecReport decode_exec_report(const MsgView& v) {
    const ExecReportMsg m = copy_out<ExecReportMsg>(v, OeType::ExecReport);
    if (m.exec_type != ExecType::Ack && m.exec_type != ExecType::Fill && m.exec_type != ExecType::Reject &&
        m.exec_type != ExecType::Cancelled) {
        throw std::runtime_error("bad exec type");
    }
    if (static_cast<std::uint8_t>(m.reason) >= static_cast<std::uint8_t>(ExecReason::Count_)) {
        throw std::runtime_error("bad exec reason");
    }
    ExecReport r;
    r.type = m.exec_type;
    r.order_id = m.cl_ord_id;
    r.last_qty = m.last_qty;
    r.last_px = m.last_px;
    r.ts_ns = m.ts_ns;
    r.leaves_qty = m.leaves_qty;
    r.reason = m.reason;
    return r;
}

void StreamDecoder::feed(const void* data, std::size_t n) {
    // Reclaim consumed space before growing, so the buffer stays small.
    if (pos_ == buf_.size()) {
        buf_.clear();
        pos_ = 0;
    } else if (pos_ >= 4'096) {
        buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(pos_));
        pos_ = 0;
    }
    const auto* p = static_cast<const unsigned char*>(data);
    buf_.insert(buf_.end(), p, p + n);
}

std::optional<MsgView> StreamDecoder::next() {
    if (buffered() < sizeof(OeHeader)) return std::nullopt;

    OeHeader h;
    std::memcpy(&h, buf_.data() + pos_, sizeof h);
    if (h.length < sizeof(OeHeader) || h.length > kOeMaxMessage) {
        throw std::runtime_error("impossible message length " + std::to_string(h.length));
    }
    if (h.version != kOeVersion) throw std::runtime_error("unsupported protocol version " + std::to_string(h.version));
    if (buffered() < h.length) return std::nullopt;  // the rest hasn't arrived yet

    const MsgView v{h.type, buf_.data() + pos_, h.length};
    pos_ += h.length;
    return v;
}

}  // namespace oms
