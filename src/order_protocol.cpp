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

CancelRequestMsg encode_cancel_request(OrderId id) {
    CancelRequestMsg m{};
    m.hdr = header<CancelRequestMsg>(OeType::CancelRequest);
    m.cl_ord_id = id;
    return m;
}

ReplaceRequestMsg encode_replace_request(const ReplaceRequest& r) {
    ReplaceRequestMsg m{};
    m.hdr = header<ReplaceRequestMsg>(OeType::ReplaceRequest);
    m.cl_ord_id = r.id;
    m.new_qty = r.new_qty;
    m.new_px = r.new_px;
    return m;
}

ExecReportMsg encode_exec_report(const ExecReport& r) {
    if (r.type == ExecType::CancelReject) throw std::logic_error("a cancel reject is a CancelRejectMsg");
    ExecReportMsg m{};
    m.hdr = header<ExecReportMsg>(OeType::ExecReport);
    m.exec_type = r.type;
    m.cl_ord_id = r.order_id;
    m.exch_order_id = r.exch_order_id;
    m.exec_id = r.exec_id;
    m.last_qty = r.last_qty;
    m.last_px = r.last_px;
    m.cum_qty = r.cum_qty;
    m.leaves_qty = r.leaves_qty;
    m.order_qty = r.order_qty;
    m.limit_px = r.limit_px;
    m.ts_ns = r.ts_ns;
    m.reason = r.reason;
    return m;
}

CancelRejectMsg encode_cancel_reject(const ExecReport& r) {
    if (r.type != ExecType::CancelReject) throw std::logic_error("not a cancel reject");
    CancelRejectMsg m{};
    m.hdr = header<CancelRejectMsg>(OeType::CancelReject);
    m.cl_ord_id = r.order_id;
    m.exch_order_id = r.exch_order_id;
    m.exec_id = r.exec_id;
    m.response_to = r.response_to;
    m.reason = r.reason;
    m.ts_ns = r.ts_ns;
    return m;
}

void append_report(const ExecReport& r, std::vector<unsigned char>& out) {
    const auto put = [&out](const auto& m) {
        const auto* p = reinterpret_cast<const unsigned char*>(&m);
        out.insert(out.end(), p, p + sizeof m);
    };
    if (r.type == ExecType::CancelReject) {
        put(encode_cancel_reject(r));
    } else {
        put(encode_exec_report(r));
    }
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

LogonMsg encode_logon(const Logon& l) {
    LogonMsg m{};
    m.hdr = header<LogonMsg>(OeType::Logon);
    m.session_key = l.session_key;
    m.last_exec_id = l.last_exec_id;
    m.heartbeat_ms = l.heartbeat_ms;
    return m;
}

LogonAckMsg encode_logon_ack(const LogonAck& a) {
    LogonAckMsg m{};
    m.hdr = header<LogonAckMsg>(OeType::LogonAck);
    m.status = a.status;
    m.instance_id = a.instance_id;
    m.replayed = a.replayed;
    m.heartbeat_ms = a.heartbeat_ms;
    return m;
}

HeartbeatMsg encode_heartbeat(std::int64_t ts_ns) {
    HeartbeatMsg m{};
    m.hdr = header<HeartbeatMsg>(OeType::Heartbeat);
    m.ts_ns = ts_ns;
    return m;
}

StatusRequestMsg encode_status_request(OrderId id) {
    StatusRequestMsg m{};
    m.hdr = header<StatusRequestMsg>(OeType::StatusRequest);
    m.cl_ord_id = id;
    return m;
}

Logon decode_logon(const MsgView& v) {
    const LogonMsg m = copy_out<LogonMsg>(v, OeType::Logon);
    return Logon{m.session_key, m.last_exec_id, m.heartbeat_ms};
}

LogonAck decode_logon_ack(const MsgView& v) {
    const LogonAckMsg m = copy_out<LogonAckMsg>(v, OeType::LogonAck);
    if (m.status != LogonStatus::New && m.status != LogonStatus::Resumed && m.status != LogonStatus::UnknownSession) {
        throw std::runtime_error("bad logon status");
    }
    return LogonAck{m.status, m.instance_id, m.replayed, m.heartbeat_ms};
}

OrderId decode_status_request(const MsgView& v) { return copy_out<StatusRequestMsg>(v, OeType::StatusRequest).cl_ord_id; }

OrderId decode_cancel_request(const MsgView& v) { return copy_out<CancelRequestMsg>(v, OeType::CancelRequest).cl_ord_id; }

ReplaceRequest decode_replace_request(const MsgView& v) {
    const ReplaceRequestMsg m = copy_out<ReplaceRequestMsg>(v, OeType::ReplaceRequest);
    return ReplaceRequest{m.cl_ord_id, m.new_qty, m.new_px};
}

namespace {
void check_reason(ExecReason r) {
    if (static_cast<std::uint8_t>(r) >= static_cast<std::uint8_t>(ExecReason::Count_)) {
        throw std::runtime_error("bad exec reason");
    }
}
}  // namespace

ExecReport decode_exec_report(const MsgView& v) {
    ExecReport r;
    if (v.type == OeType::CancelReject) {
        const CancelRejectMsg m = copy_out<CancelRejectMsg>(v, OeType::CancelReject);
        if (m.response_to != ResponseTo::Cancel && m.response_to != ResponseTo::Replace) {
            throw std::runtime_error("bad cancel-reject response-to");
        }
        check_reason(m.reason);
        r.type = ExecType::CancelReject;
        r.order_id = m.cl_ord_id;
        r.exch_order_id = m.exch_order_id;
        r.exec_id = m.exec_id;
        r.response_to = m.response_to;
        r.reason = m.reason;
        r.ts_ns = m.ts_ns;
        return r;
    }
    const ExecReportMsg m = copy_out<ExecReportMsg>(v, OeType::ExecReport);
    if (m.exec_type != ExecType::Ack && m.exec_type != ExecType::Fill && m.exec_type != ExecType::Reject &&
        m.exec_type != ExecType::Cancelled && m.exec_type != ExecType::Replaced && m.exec_type != ExecType::Status) {
        throw std::runtime_error("bad exec type");
    }
    check_reason(m.reason);
    r.type = m.exec_type;
    r.order_id = m.cl_ord_id;
    r.exch_order_id = m.exch_order_id;
    r.exec_id = m.exec_id;
    r.last_qty = m.last_qty;
    r.last_px = m.last_px;
    r.cum_qty = m.cum_qty;
    r.leaves_qty = m.leaves_qty;
    r.order_qty = m.order_qty;
    r.limit_px = m.limit_px;
    r.ts_ns = m.ts_ns;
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
    if (h.version != version_) throw std::runtime_error("unsupported protocol version " + std::to_string(h.version));
    if (buffered() < h.length) return std::nullopt;  // the rest hasn't arrived yet

    const MsgView v{h.type, buf_.data() + pos_, h.length};
    pos_ += h.length;
    return v;
}

}  // namespace oms
