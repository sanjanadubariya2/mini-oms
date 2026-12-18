#include "check.h"
#include "exchange_sim.h"
#include "execution.h"
#include "oms.h"

#include <vector>

namespace {

using namespace oms;

Tick tick(SeqNum seq, Price bid, Price ask) {
    return Tick{seq, static_cast<TimestampNs>(seq), bid, ask, (bid + ask) / 2, 100};
}

Order order(OrderId id, Side side, OrderType type, Qty qty, Price limit = 0) {
    Order o;
    o.id = id;
    o.side = side;
    o.type = type;
    o.qty = qty;
    o.limit_px = limit;
    return o;
}

void test_rejects_without_market_or_bad_order() {
    ExchangeSim ex;
    ex.send_order(order(1, Side::Buy, OrderType::Market, 10));
    ex.on_tick(tick(1, 995, 1005));
    ex.send_order(order(2, Side::Buy, OrderType::Market, 0));
    ex.send_order(order(3, Side::Buy, OrderType::Limit, 10, 0));
    const auto r = ex.take_reports();
    CHECK(r.size() == 3);
    for (const auto& x : r) CHECK(x.type == ExecType::Reject);
}

void test_market_orders_fill_at_touch() {
    ExchangeSim ex;
    ex.on_tick(tick(1, 995, 1005));
    ex.send_order(order(1, Side::Buy, OrderType::Market, 10));
    ex.send_order(order(2, Side::Sell, OrderType::Market, 5));
    const auto r = ex.take_reports();
    CHECK(r.size() == 4);
    CHECK(r[0].type == ExecType::Ack && r[0].order_id == 1);
    CHECK(r[1].type == ExecType::Fill && r[1].last_qty == 10 && r[1].last_px == 1005);  // buy at ask
    CHECK(r[3].type == ExecType::Fill && r[3].last_qty == 5 && r[3].last_px == 995);    // sell at bid
    CHECK(ex.take_reports().empty());  // outbox drained
}

void test_limit_orders_rest_then_fill() {
    ExchangeSim ex;
    ex.on_tick(tick(1, 995, 1005));
    ex.send_order(order(1, Side::Buy, OrderType::Limit, 10, 1010));  // crosses: fills at ask 1005
    ex.send_order(order(2, Side::Buy, OrderType::Limit, 10, 990));   // rests
    auto r = ex.take_reports();
    CHECK(r.size() == 3);
    CHECK(r[1].type == ExecType::Fill && r[1].last_px == 1005);
    CHECK(r[2].type == ExecType::Ack && r[2].order_id == 2);
    CHECK(ex.resting_orders() == 1);

    ex.on_tick(tick(2, 985, 995));  // ask 995 > 990: still resting
    CHECK(ex.take_reports().empty());
    ex.on_tick(tick(3, 975, 985));  // ask 985 <= 990: fills at its limit
    r = ex.take_reports();
    CHECK(r.size() == 1);
    CHECK(r[0].type == ExecType::Fill && r[0].order_id == 2 && r[0].last_px == 990 && r[0].last_qty == 10);
    CHECK(ex.resting_orders() == 0);
}

// Execution -> Exchange -> OMS, wired together like main.cpp.
void test_round_trip_through_oms() {
    ExchangeSim ex;
    OMS o;
    Execution exec(o, ex);
    ex.on_tick(tick(1, 995, 1005));

    const OrderId id = exec.send(OrderIntent{Side::Buy, OrderType::Market, 10, 0}, 0);
    for (const auto& r : ex.take_reports()) o.on_exec_report(r);

    CHECK(o.find(id)->status == OrderStatus::Filled);
    CHECK(o.view(1000).position == 10);
    CHECK(o.view(1000).avg_px == 1005);
    CHECK(o.stats().anomalies == 0);
}

}  // namespace

int main() {
    test_rejects_without_market_or_bad_order();
    test_market_orders_fill_at_touch();
    test_limit_orders_rest_then_fill();
    test_round_trip_through_oms();
    return check_summary("exchange_sim");
}
