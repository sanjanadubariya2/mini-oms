// Order-entry wire format and TCP stream reassembly: pure logic, no sockets.

#include "check.h"
#include "order_protocol.h"

#include <cstring>
#include <vector>

namespace {

using namespace oms;

Order order(OrderId id, Side side, Qty qty, Price px = 0) {
    Order o;
    o.id = id;
    o.side = side;
    o.type = px ? OrderType::Limit : OrderType::Market;
    o.qty = qty;
    o.limit_px = px;
    return o;
}

template <typename Msg>
std::vector<unsigned char> bytes(const Msg& m) {
    std::vector<unsigned char> b(sizeof m);
    std::memcpy(b.data(), &m, sizeof m);
    return b;
}

void test_round_trip() {
    StreamDecoder d;
    const auto a = bytes(encode_new_order(order(7, Side::Sell, 250, 12'345)));
    d.feed(a.data(), a.size());
    const auto m = d.next();
    CHECK(m && m->type == OeType::NewOrder && m->len == sizeof(NewOrderMsg));
    const Order o = decode_new_order(*m);
    CHECK(o.id == 7 && o.side == Side::Sell && o.type == OrderType::Limit && o.qty == 250 && o.limit_px == 12'345);

    const auto b = bytes(encode_exec_report(ExecReport{ExecType::Fill, 7, 250, 12'340, 99}));
    d.feed(b.data(), b.size());
    const auto r = decode_exec_report(*d.next());
    CHECK(r.type == ExecType::Fill && r.order_id == 7 && r.last_qty == 250 && r.last_px == 12'340 && r.ts_ns == 99);
    CHECK(!d.next() && d.buffered() == 0);
}

void test_one_byte_at_a_time() {
    StreamDecoder d;
    const auto b = bytes(encode_exec_report(ExecReport{ExecType::Ack, 42, 0, 0, 1}));
    for (std::size_t i = 0; i < b.size(); ++i) {
        CHECK(!d.next());  // never a message before the last byte
        d.feed(&b[i], 1);
    }
    const auto m = d.next();
    CHECK(m && decode_exec_report(*m).order_id == 42);
}

void test_many_messages_in_one_read() {
    std::vector<unsigned char> stream;
    for (OrderId id = 1; id <= 5; ++id) {
        const auto b = bytes(encode_new_order(order(id, Side::Buy, 10)));
        stream.insert(stream.end(), b.begin(), b.end());
    }
    StreamDecoder d;
    d.feed(stream.data(), stream.size() - 3);  // the 5th message is cut short
    std::vector<OrderId> ids;
    while (const auto m = d.next()) ids.push_back(decode_new_order(*m).id);
    CHECK((ids == std::vector<OrderId>{1, 2, 3, 4}));

    d.feed(stream.data() + stream.size() - 3, 3);  // the rest arrives
    const auto m = d.next();
    CHECK(m && decode_new_order(*m).id == 5);
}

void test_long_streams_reuse_the_buffer() {
    StreamDecoder d;
    const auto b = bytes(encode_new_order(order(1, Side::Buy, 10)));
    for (int i = 0; i < 10'000; ++i) {
        d.feed(b.data(), b.size());
        CHECK(d.next().has_value());
    }
    CHECK(d.buffered() == 0);
}

void test_bad_streams_throw() {
    const auto with_header = [](std::uint16_t len, std::uint8_t version) {
        StreamDecoder d;
        const OeHeader h{len, OeType::NewOrder, version};
        d.feed(&h, sizeof h);
        return d;
    };
    {
        auto d = with_header(2, kOeVersion);  // shorter than its own header
        CHECK_THROWS(d.next());
    }
    {
        auto d = with_header(60'000, kOeVersion);  // absurdly long
        CHECK_THROWS(d.next());
    }
    {
        auto d = with_header(sizeof(NewOrderMsg), 9);  // unknown version
        CHECK_THROWS(d.next());
    }
}

void test_decode_checks_type_and_enums() {
    StreamDecoder d;
    const auto b = bytes(encode_exec_report(ExecReport{ExecType::Ack, 1, 0, 0, 0}));
    d.feed(b.data(), b.size());
    const auto m = d.next();
    CHECK_THROWS(decode_new_order(*m));  // it's an exec report

    NewOrderMsg bad = encode_new_order(order(1, Side::Buy, 10));
    std::memset(&bad.side, 7, 1);
    const auto c = bytes(bad);
    d.feed(c.data(), c.size());
    CHECK_THROWS(decode_new_order(*d.next()));
}

// Version 2 fields (still in v3): time in force on orders; leaves qty and reason on reports.
void test_v2_fields_round_trip() {
    static_assert(sizeof(NewOrderMsg) == 31);
    StreamDecoder d;
    Order o = order(9, Side::Buy, 100, 50'000);
    o.tif = TimeInForce::Fok;
    const auto a = bytes(encode_new_order(o));
    d.feed(a.data(), a.size());
    CHECK(decode_new_order(*d.next()).tif == TimeInForce::Fok);

    ExecReport r{ExecType::Cancelled, 9, 40, 0, 123};
    r.leaves_qty = 0;
    r.reason = ExecReason::IocRemainder;
    const auto b = bytes(encode_exec_report(r));
    d.feed(b.data(), b.size());
    const ExecReport back = decode_exec_report(*d.next());
    CHECK(back.type == ExecType::Cancelled && back.last_qty == 40 && back.reason == ExecReason::IocRemainder);

    ExecReport f{ExecType::Fill, 9, 60, 50'000, 124};
    f.leaves_qty = 40;
    const auto c = bytes(encode_exec_report(f));
    d.feed(c.data(), c.size());
    CHECK(decode_exec_report(*d.next()).leaves_qty == 40);
}

void test_v2_bad_enums_throw() {
    StreamDecoder d;
    NewOrderMsg bad_tif = encode_new_order(order(1, Side::Buy, 10));
    std::memset(&bad_tif.tif, 9, 1);
    const auto a = bytes(bad_tif);
    d.feed(a.data(), a.size());
    CHECK_THROWS(decode_new_order(*d.next()));

    ExecReportMsg bad_reason = encode_exec_report(ExecReport{ExecType::Reject, 1, 0, 0, 0});
    std::memset(&bad_reason.reason, 200, 1);
    const auto b = bytes(bad_reason);
    d.feed(b.data(), b.size());
    CHECK_THROWS(decode_exec_report(*d.next()));

    ExecReportMsg bad_type = encode_exec_report(ExecReport{ExecType::Reject, 1, 0, 0, 0});
    std::memset(&bad_type.exec_type, 9, 1);
    const auto c = bytes(bad_type);
    d.feed(c.data(), c.size());
    CHECK_THROWS(decode_exec_report(*d.next()));
}

// Version 3 (Phase 2): cancel / replace requests, cancel rejects, ids and quantities on reports.
void test_v3_messages_round_trip() {
    static_assert(sizeof(ExecReportMsg) == 86 && sizeof(CancelRequestMsg) == 12 && sizeof(ReplaceRequestMsg) == 28 &&
                  sizeof(CancelRejectMsg) == 38);
    CHECK(kOeVersion >= 3);  // v4 only added messages
    StreamDecoder d;

    const auto a = bytes(encode_cancel_request(17));
    d.feed(a.data(), a.size());
    auto m = d.next();
    CHECK(m && m->type == OeType::CancelRequest && decode_cancel_request(*m) == 17);
    CHECK_THROWS(decode_new_order(*m));

    const auto b = bytes(encode_replace_request(ReplaceRequest{18, 300, 50'005}));
    d.feed(b.data(), b.size());
    m = d.next();
    const ReplaceRequest rr = decode_replace_request(*m);
    CHECK(m->type == OeType::ReplaceRequest && rr.id == 18 && rr.new_qty == 300 && rr.new_px == 50'005);

    ExecReport f{ExecType::Fill, 9, 60, 50'000, 124};
    f.exch_order_id = 1'001;
    f.exec_id = 77;
    f.cum_qty = 160;
    f.leaves_qty = 40;
    f.order_qty = 200;
    f.limit_px = 50'005;
    std::vector<unsigned char> stream;
    append_report(f, stream);
    ExecReport cr{ExecType::CancelReject, 9, 0, 0, 125};
    cr.exch_order_id = 1'001;
    cr.exec_id = 78;
    cr.response_to = ResponseTo::Replace;
    cr.reason = ExecReason::TooLateToCancel;
    append_report(cr, stream);
    CHECK(stream.size() == sizeof(ExecReportMsg) + sizeof(CancelRejectMsg));
    d.feed(stream.data(), stream.size());

    const ExecReport back = decode_exec_report(*d.next());
    CHECK(back.type == ExecType::Fill && back.exch_order_id == 1'001 && back.exec_id == 77 && back.cum_qty == 160 &&
          back.leaves_qty == 40 && back.order_qty == 200 && back.limit_px == 50'005);
    m = d.next();
    CHECK(m && m->type == OeType::CancelReject);
    const ExecReport rej = decode_exec_report(*m);
    CHECK(rej.type == ExecType::CancelReject && rej.order_id == 9 && rej.exec_id == 78 &&
          rej.response_to == ResponseTo::Replace && rej.reason == ExecReason::TooLateToCancel && rej.ts_ns == 125);
    CHECK(!d.next());

    CHECK_THROWS(encode_exec_report(cr));  // a cancel reject has its own message
    CHECK_THROWS(encode_cancel_reject(f));
}

void test_v3_bad_values_throw() {
    StreamDecoder d;
    ExecReport cr{ExecType::CancelReject, 1, 0, 0, 0};
    cr.response_to = ResponseTo::Cancel;
    CancelRejectMsg bad_to = encode_cancel_reject(cr);
    std::memset(&bad_to.response_to, 0, 1);  // None is not a valid answer
    auto a = bytes(bad_to);
    d.feed(a.data(), a.size());
    CHECK_THROWS(decode_exec_report(*d.next()));

    CancelRejectMsg bad_reason = encode_cancel_reject(cr);
    std::memset(&bad_reason.reason, 250, 1);
    a = bytes(bad_reason);
    d.feed(a.data(), a.size());
    CHECK_THROWS(decode_exec_report(*d.next()));

    ExecReportMsg as_reject = encode_exec_report(ExecReport{ExecType::Ack, 1, 0, 0, 0});
    std::memset(&as_reject.exec_type, static_cast<int>(ExecType::CancelReject), 1);  // wrong message for it
    a = bytes(as_reject);
    d.feed(a.data(), a.size());
    CHECK_THROWS(decode_exec_report(*d.next()));

    // A v2 peer: the header version check refuses it before any field is read.
    OeHeader old{static_cast<std::uint16_t>(sizeof(NewOrderMsg)), OeType::NewOrder, 2};
    StreamDecoder d2;
    d2.feed(&old, sizeof old);
    CHECK_THROWS(d2.next());
}

}  // namespace

// Version 4 (Phase 3): the session layer.
void test_v4_session_messages() {
    static_assert(sizeof(LogonMsg) == 24 && sizeof(LogonAckMsg) == 21 && sizeof(HeartbeatMsg) == 12 &&
                  sizeof(StatusRequestMsg) == 12);
    CHECK(kOeVersion == 4);
    StreamDecoder d;
    std::vector<unsigned char> s;
    const auto put = [&](const auto& m) {
        const auto b = bytes(m);
        s.insert(s.end(), b.begin(), b.end());
    };
    put(encode_logon(Logon{0xABCD, 991, 250}));
    put(encode_logon_ack(LogonAck{LogonStatus::Resumed, 77, 12, 250}));
    put(encode_heartbeat(123'456));
    put(encode_status_request(31));
    ExecReport st{ExecType::Status, 31, 0, 0, 5};
    st.exec_id = 40;
    st.cum_qty = 10;
    st.leaves_qty = 90;
    st.order_qty = 100;
    append_report(st, s);
    d.feed(s.data(), s.size());

    auto m = d.next();
    CHECK(m && m->type == OeType::Logon);
    const Logon l = decode_logon(*m);
    CHECK(l.session_key == 0xABCD && l.last_exec_id == 991 && l.heartbeat_ms == 250);
    CHECK_THROWS(decode_logon_ack(*m));
    m = d.next();
    const LogonAck a = decode_logon_ack(*m);
    CHECK(a.status == LogonStatus::Resumed && a.instance_id == 77 && a.replayed == 12 && a.heartbeat_ms == 250);
    m = d.next();
    CHECK(m && m->type == OeType::Heartbeat);
    m = d.next();
    CHECK(m && m->type == OeType::StatusRequest && decode_status_request(*m) == 31);
    m = d.next();
    const ExecReport r = decode_exec_report(*m);
    CHECK(r.type == ExecType::Status && r.order_id == 31 && r.exec_id == 40 && r.cum_qty == 10 && r.leaves_qty == 90);
    CHECK(!d.next());

    LogonAckMsg bad = encode_logon_ack(LogonAck{LogonStatus::New, 1, 0, 0});
    bad.status = static_cast<LogonStatus>(9);
    const auto b = bytes(bad);
    d.feed(b.data(), b.size());
    CHECK_THROWS(decode_logon_ack(*d.next()));

    // A v3 peer is refused by the header check, as v2 peers were by v3.
    StreamDecoder v3(3);
    const auto c = bytes(encode_heartbeat(1));
    v3.feed(c.data(), c.size());
    CHECK_THROWS(v3.next());
}

int main() {
    test_v4_session_messages();
    test_v3_messages_round_trip();
    test_v3_bad_values_throw();
    test_v2_fields_round_trip();
    test_v2_bad_enums_throw();
    test_round_trip();
    test_one_byte_at_a_time();
    test_many_messages_in_one_read();
    test_long_streams_reuse_the_buffer();
    test_bad_streams_throw();
    test_decode_checks_type_and_enums();
    return check_summary("order_protocol");
}
