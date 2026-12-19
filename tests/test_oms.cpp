#include "check.h"
#include "oms.h"

namespace {

using namespace oms;

ExecReport ack(OrderId id) { return ExecReport{ExecType::Ack, id, 0, 0, 0}; }
ExecReport reject(OrderId id) { return ExecReport{ExecType::Reject, id, 0, 0, 0}; }
ExecReport fill(OrderId id, Qty q, Price px) { return ExecReport{ExecType::Fill, id, q, px, 0}; }
ExecReport cancelled(OrderId id, Qty q) { return ExecReport{ExecType::Cancelled, id, q, 0, 0}; }

OrderId new_order(OMS& o, Side side, Qty qty) {
    return o.on_new_order(OrderIntent{side, OrderType::Market, qty, 0}, 0).id;
}

// Send, ack and fully fill one order.
void trade(OMS& o, Side side, Qty qty, Price px) {
    const OrderId id = new_order(o, side, qty);
    o.on_exec_report(ack(id));
    o.on_exec_report(fill(id, qty, px));
}

void test_lifecycle_and_partial_fills() {
    OMS o;
    const OrderId id = new_order(o, Side::Buy, 100);
    CHECK(id == 1);
    CHECK(o.find(id)->status == OrderStatus::PendingNew);
    CHECK(o.view(0).open_buy_qty == 100);

    o.on_exec_report(ack(id));
    CHECK(o.find(id)->status == OrderStatus::Working);

    o.on_exec_report(fill(id, 30, 10'000));
    CHECK(o.find(id)->status == OrderStatus::PartiallyFilled);
    CHECK(o.find(id)->remaining() == 70);
    CHECK(o.view(0).open_buy_qty == 70);
    CHECK(o.view(0).position == 30);

    o.on_exec_report(fill(id, 70, 10'000));
    CHECK(o.find(id)->status == OrderStatus::Filled);
    CHECK(o.view(0).open_buy_qty == 0);
    CHECK(o.open_orders() == 0);
    CHECK(o.fills().size() == 2);
    CHECK(o.stats().anomalies == 0);
}

void test_reject_releases_open_qty() {
    OMS o;
    const OrderId id = new_order(o, Side::Sell, 50);
    CHECK(o.view(0).open_sell_qty == 50);
    o.on_exec_report(reject(id));
    CHECK(o.find(id)->status == OrderStatus::Rejected);
    CHECK(o.view(0).open_sell_qty == 0);
    CHECK(o.stats().rejects == 1);
}

void test_anomalies_are_ignored() {
    OMS o;
    o.on_exec_report(ack(99));  // unknown order
    const OrderId id = new_order(o, Side::Buy, 10);
    o.on_exec_report(fill(id, 10, 100));  // fill before ack
    CHECK(o.view(0).position == 0);
    o.on_exec_report(ack(id));
    o.on_exec_report(ack(id));            // duplicate ack
    o.on_exec_report(fill(id, 11, 100));  // overfill
    CHECK(o.view(0).position == 0);
    o.on_exec_report(fill(id, 10, 100));
    o.on_exec_report(reject(id));         // reject after filled
    CHECK(o.find(id)->status == OrderStatus::Filled);
    CHECK(o.stats().anomalies == 5);
}

void test_position_and_pnl() {
    OMS o;
    trade(o, Side::Buy, 10, 10'000);   // long 10 @ 100
    trade(o, Side::Buy, 10, 11'000);   // long 20 @ 105
    PositionView v = o.view(11'000);
    CHECK(v.position == 20 && v.avg_px == 10'500);
    CHECK(v.unrealized_pnl == 20 * 500);
    CHECK(v.realized_pnl == 0);

    trade(o, Side::Sell, 5, 12'000);   // close 5: +15 each
    v = o.view(12'000);
    CHECK(v.position == 15 && v.avg_px == 10'500);
    CHECK(v.realized_pnl == 5 * 1'500);

    trade(o, Side::Sell, 25, 9'000);   // close 15 at -15 each, then short 10 @ 90
    v = o.view(8'000);
    CHECK(v.position == -10 && v.avg_px == 9'000);
    CHECK(v.realized_pnl == 7'500 - 15 * 1'500);
    CHECK(v.unrealized_pnl == 10 * 1'000);  // short gains when price falls

    trade(o, Side::Buy, 10, 8'000);    // flat
    v = o.view(8'000);
    CHECK(v.position == 0 && v.avg_px == 0 && v.unrealized_pnl == 0);
    CHECK(v.realized_pnl == 7'500 - 22'500 + 10'000);
    CHECK(o.stats().bought_qty == 30 && o.stats().sold_qty == 30);
}

// The exchange cancels the unfilled rest of an order (IOC remainder, expiry, ...).
void test_cancel_releases_the_remainder() {
    OMS o;
    const OrderId id = new_order(o, Side::Buy, 100);
    o.on_exec_report(ack(id));
    o.on_exec_report(fill(id, 30, 10'000));
    CHECK(o.view(0).open_buy_qty == 70);
    o.on_exec_report(cancelled(id, 70));
    CHECK(o.find(id)->status == OrderStatus::Cancelled && !o.find(id)->is_open());
    CHECK(o.find(id)->cum_qty == 30);
    CHECK(o.view(0).open_buy_qty == 0 && o.view(0).position == 30);
    CHECK(o.stats().cancels == 1 && o.stats().cancelled_qty == 70 && o.stats().anomalies == 0);
    CHECK(o.open_orders() == 0);

    // Cancelled straight after the ACK (nothing filled) is fine too.
    const OrderId id2 = new_order(o, Side::Sell, 20);
    o.on_exec_report(ack(id2));
    o.on_exec_report(cancelled(id2, 20));
    CHECK(o.view(0).open_sell_qty == 0 && o.stats().cancels == 2);
}

void test_bad_cancels_are_anomalies() {
    OMS o;
    const OrderId id = new_order(o, Side::Buy, 100);
    o.on_exec_report(cancelled(id, 100));  // before the ACK
    CHECK(o.stats().anomalies == 1 && o.find(id)->status == OrderStatus::PendingNew);
    o.on_exec_report(ack(id));
    o.on_exec_report(fill(id, 40, 10'000));
    o.on_exec_report(cancelled(id, 100));  // more than is still open
    CHECK(o.stats().anomalies == 2 && o.find(id)->status == OrderStatus::PartiallyFilled);
    o.on_exec_report(fill(id, 60, 10'000));
    o.on_exec_report(cancelled(id, 0));    // after it filled
    CHECK(o.stats().anomalies == 3 && o.find(id)->status == OrderStatus::Filled);
    CHECK(o.view(0).open_buy_qty == 0);
}

}  // namespace

int main() {
    test_cancel_releases_the_remainder();
    test_bad_cancels_are_anomalies();
    test_lifecycle_and_partial_fills();
    test_reject_releases_open_qty();
    test_anomalies_are_ignored();
    test_position_and_pnl();
    return check_summary("oms");
}
