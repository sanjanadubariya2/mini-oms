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

}  // namespace

int main() {
    test_round_trip();
    test_one_byte_at_a_time();
    test_many_messages_in_one_read();
    test_long_streams_reuse_the_buffer();
    test_bad_streams_throw();
    test_decode_checks_type_and_enums();
    return check_summary("order_protocol");
}
