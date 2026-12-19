// Phase 2: order lifecycle. OMS state machine (unit), cancel / replace in the matching engine
// and the touch simulator, the cancel-vs-fill races over real TCP, risk on replace, the
// disconnect -> UNCERTAIN path, and accounting invariants under a seeded random workload.

#include "check.h"
#include "exchange_sim.h"
#include "matching_engine.h"
#include "oms.h"
#include "order_server.h"
#include "pipeline.h"
#include "strategy.h"
#include "tcp_gateway.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

using namespace oms;
using namespace std::chrono_literals;

Tick tick(SeqNum seq, Price bid, Price ask, std::uint32_t volume = 100) {
    return Tick{seq, static_cast<TimestampNs>(seq), bid, ask, (bid + ask) / 2, volume};
}

OrderIntent limit(Side side, Qty qty, Price px, TimeInForce tif = TimeInForce::Day) {
    OrderIntent i;
    i.side = side;
    i.type = OrderType::Limit;
    i.qty = qty;
    i.limit_px = px;
    i.tif = tif;
    return i;
}

OrderIntent market(Side side, Qty qty) {
    OrderIntent i;
    i.side = side;
    i.type = OrderType::Market;
    i.qty = qty;
    return i;
}

bool invariants_hold(const OMS& o) {
    std::string why;
    if (o.check_invariants(&why)) return true;
    std::fprintf(stderr, "    invariant broken: %s\n", why.c_str());
    return false;
}

// ---------------------------------------------------------------- OMS unit tests
// Reports are written by hand, as the exchange would send them (v3: ids, cum, leaves).

struct Rep {
    ExecType   type;
    OrderId    id;
    ExecId     exec;
    Qty        last_qty = 0;
    Price      last_px  = 0;
    Qty        cum      = 0;
    Qty        leaves   = 0;
    Qty        order_qty = 0;
    Price      limit_px  = 0;
    ExecReason reason   = ExecReason::None;
    ResponseTo to       = ResponseTo::None;

    operator ExecReport() const {
        ExecReport r;
        r.type = type;
        r.order_id = id;
        r.exec_id = exec;
        r.exch_order_id = 1'000 + id;
        r.last_qty = last_qty;
        r.last_px = last_px;
        r.cum_qty = cum;
        r.leaves_qty = leaves;
        r.order_qty = order_qty;
        r.limit_px = limit_px;
        r.reason = reason;
        r.response_to = to;
        return r;
    }
};

// A working buy limit 100 @ 1000 (order id 1, exec id 1 used by its ACK).
OrderId working_buy(OMS& o) {
    const OrderId id = o.on_new_order(limit(Side::Buy, 100, 1'000), 0).id;
    o.on_exec_report(Rep{ExecType::Ack, id, 1, 0, 0, 0, 100, 100, 1'000});
    return id;
}

void test_multiple_partial_fills_and_rounding() {
    OMS o;
    const OrderId id = o.on_new_order(limit(Side::Buy, 100, 1'010), 0).id;
    CHECK(o.find(id)->status == OrderStatus::PendingNew && o.view(0).open_buy_qty == 100);
    o.on_exec_report(Rep{ExecType::Ack, id, 1, 0, 0, 0, 100, 100, 1'010});
    CHECK(o.find(id)->status == OrderStatus::Working && o.find(id)->exch_order_id == 1'001);

    o.on_exec_report(Rep{ExecType::Fill, id, 2, 30, 1'001, 30, 70});
    CHECK(o.find(id)->status == OrderStatus::PartiallyFilled && o.find(id)->leaves() == 70);
    CHECK(o.view(0).open_buy_qty == 70 && o.view(0).filled_buy_qty == 30);
    o.on_exec_report(Rep{ExecType::Fill, id, 3, 30, 1'002, 60, 40});
    o.on_exec_report(Rep{ExecType::Fill, id, 4, 40, 1'004, 100, 0});
    const Order& f = *o.find(id);
    CHECK(f.status == OrderStatus::Filled && f.cum_qty == 100 && f.leaves() == 0);
    // Notional is exact; only the average is rounded, half up, to the paisa.
    CHECK(f.cum_notional == 30 * 1'001 + 30 * 1'002 + 40 * 1'004);  // 100,250 -> 1002.50
    CHECK(rounded_avg_price(f.cum_notional, f.cum_qty) == 1'003);
    CHECK(rounded_avg_price(100'249, 100) == 1'002 && rounded_avg_price(5, 0) == 0);
    CHECK(o.view(0).open_buy_qty == 0 && o.stats().anomalies == 0);
    CHECK(invariants_hold(o));
}

void test_pending_cancel_keeps_its_reservation_and_takes_fills() {
    OMS o;
    const OrderId id = working_buy(o);
    CHECK(o.request_cancel(id));
    CHECK(o.find(id)->status == OrderStatus::PendingCancel);
    CHECK(o.view(0).open_buy_qty == 100);  // not released until the exchange confirms
    CHECK(!o.request_cancel(id) && !o.request_replace(id, 50, 1'000));  // one request at a time
    CHECK(o.stats().requests_refused == 2);

    // The fill crossed the cancel on the wire: applied, the order stays PENDING_CANCEL.
    o.on_exec_report(Rep{ExecType::Fill, id, 2, 40, 1'000, 40, 60});
    CHECK(o.find(id)->status == OrderStatus::PendingCancel && o.find(id)->cum_qty == 40);
    CHECK(o.view(0).open_buy_qty == 60 && o.view(0).position == 40);

    o.on_exec_report(Rep{ExecType::Cancelled, id, 3, 60, 0, 40, 0, 100, 1'000, ExecReason::UserCancel});
    CHECK(o.find(id)->status == OrderStatus::Cancelled && o.view(0).open_buy_qty == 0);
    CHECK(o.stats().cancelled_qty == 60 && o.stats().anomalies == 0);
    CHECK(invariants_hold(o));
}

void test_filled_before_the_cancel_completes() {
    OMS o;
    const OrderId id = working_buy(o);
    CHECK(o.request_cancel(id));
    o.on_exec_report(Rep{ExecType::Fill, id, 2, 100, 999, 100, 0});
    CHECK(o.find(id)->status == OrderStatus::Filled && o.view(0).open_buy_qty == 0);
    // The exchange answers the cancel after the fill: too late. Expected, nothing to undo.
    o.on_exec_report(Rep{ExecType::CancelReject, id, 3, 0, 0, 0, 0, 0, 0, ExecReason::TooLateToCancel,
                         ResponseTo::Cancel});
    CHECK(o.find(id)->status == OrderStatus::Filled && o.find(id)->cum_qty == 100);
    CHECK(o.stats().late_rejects == 1 && o.stats().cancel_rejects == 1 && o.stats().anomalies == 0);
    CHECK(invariants_hold(o));
}

void test_rejected_replace_keeps_the_old_terms() {
    OMS o;
    const OrderId id = working_buy(o);
    CHECK(o.request_replace(id, 150, 1'005));
    const Order& p = *o.find(id);
    CHECK(p.status == OrderStatus::PendingReplace && p.qty == 100 && p.limit_px == 1'000);
    CHECK(o.view(0).open_buy_qty == 150);  // worst case: the larger of old and new
    o.on_exec_report(Rep{ExecType::CancelReject, id, 2, 0, 0, 0, 100, 100, 1'000, ExecReason::InvalidReplace,
                         ResponseTo::Replace});
    CHECK(p.status == OrderStatus::Working && p.qty == 100 && p.limit_px == 1'000 && p.pending_qty == 0);
    CHECK(o.view(0).open_buy_qty == 100 && o.stats().replace_rejects == 1);
    CHECK(invariants_hold(o));
}

void test_accepted_replace_down_and_up() {
    OMS o;
    const OrderId id = working_buy(o);
    o.on_exec_report(Rep{ExecType::Fill, id, 2, 20, 1'000, 20, 80});
    CHECK(o.request_replace(id, 60, 1'000));  // total 60: 40 still to work
    CHECK(o.view(0).open_buy_qty == 80);       // reduction not released before it is confirmed
    o.on_exec_report(Rep{ExecType::Replaced, id, 3, 0, 0, 20, 40, 60, 1'000});
    CHECK(o.find(id)->status == OrderStatus::PartiallyFilled && o.find(id)->qty == 60 && o.view(0).open_buy_qty == 40);

    CHECK(o.request_replace(id, 120, 1'010));
    CHECK(o.view(0).open_buy_qty == 100);  // reserved for the larger terms straight away
    o.on_exec_report(Rep{ExecType::Replaced, id, 4, 0, 0, 20, 100, 120, 1'010});
    CHECK(o.find(id)->qty == 120 && o.find(id)->limit_px == 1'010 && o.view(0).open_buy_qty == 100);
    CHECK(o.stats().replaces == 2 && o.stats().anomalies == 0);
    CHECK(invariants_hold(o));
}

void test_duplicate_and_unknown_reports() {
    OMS o;
    const OrderId id = working_buy(o);
    const ExecReport fill = Rep{ExecType::Fill, id, 2, 10, 1'000, 10, 90};
    o.on_exec_report(fill);
    o.on_exec_report(fill);  // resent: same exec id
    o.on_exec_report(Rep{ExecType::Ack, id, 1, 0, 0, 0, 100, 100, 1'000});  // an older one, replayed
    CHECK(o.find(id)->cum_qty == 10 && o.stats().fills == 1 && o.stats().duplicate_reports == 2);
    CHECK(o.stats().anomalies == 0);

    o.on_exec_report(Rep{ExecType::Fill, 99, 7, 10, 1'000, 10, 0});
    CHECK(o.stats().unknown_order_reports == 1 && o.stats().anomalies == 1 && o.stats().fills == 1);

    // A second submission with this id was refused: says nothing about the original.
    o.on_exec_report(Rep{ExecType::Reject, id, 8, 0, 0, 0, 0, 0, 0, ExecReason::DuplicateId});
    CHECK(o.find(id)->status == OrderStatus::PartiallyFilled && o.stats().duplicate_submission_rejects == 1);
    CHECK(invariants_hold(o));
}

void test_illegal_transitions_change_nothing() {
    OMS o;
    const OrderId a = o.on_new_order(limit(Side::Buy, 100, 1'000), 0).id;
    o.on_exec_report(Rep{ExecType::Fill, a, 1, 10, 1'000, 10, 90});  // fill before ACK
    CHECK(o.find(a)->status == OrderStatus::PendingNew && o.find(a)->cum_qty == 0);
    o.on_exec_report(Rep{ExecType::Ack, a, 2, 0, 0, 0, 100, 100, 1'000});
    o.on_exec_report(Rep{ExecType::Ack, a, 3, 0, 0, 0, 100, 100, 1'000});       // second ACK
    o.on_exec_report(Rep{ExecType::Replaced, a, 4, 0, 0, 0, 50, 50, 1'000});    // nothing pending
    o.on_exec_report(Rep{ExecType::Fill, a, 5, 101, 1'000, 101, 0});           // overfill
    o.on_exec_report(Rep{ExecType::Cancelled, a, 6, 40, 0, 0, 0});             // wrong qty
    o.on_exec_report(Rep{ExecType::CancelReject, a, 7, 0, 0, 0, 0, 0, 0, ExecReason::TooLateToCancel,
                         ResponseTo::Cancel});  // no request
    const Order& x = *o.find(a);
    CHECK(x.status == OrderStatus::Working && x.cum_qty == 0 && x.qty == 100);
    CHECK(o.stats().anomalies == 6 && o.view(0).open_buy_qty == 100);

    // Requests the OMS refuses before anything is sent.
    const OrderId m = o.on_new_order(market(Side::Buy, 10), 0).id;
    CHECK(!o.request_cancel(m));                    // PENDING_NEW
    o.on_exec_report(Rep{ExecType::Ack, m, 8, 0, 0, 0, 10, 10, 0});
    CHECK(!o.request_replace(m, 20, 1'000));        // a market order has no terms to change
    CHECK(!o.request_replace(a, 100, 1'000));       // no change
    CHECK(!o.request_replace(a, 0, 1'000) && !o.request_replace(a, 50, 0));
    CHECK(!o.request_cancel(42));                   // unknown
    CHECK(invariants_hold(o));
}

void test_uncertain_orders() {
    OMS o;
    const OrderId a = working_buy(o);                                   // exec 1
    const OrderId b = o.on_new_order(limit(Side::Sell, 50, 1'100), 0).id;
    o.on_exec_report(Rep{ExecType::Ack, b, 2, 0, 0, 0, 50, 50, 1'100});

    // A fill whose cum says we missed 20 shares: the position can't be trusted for it.
    o.on_exec_report(Rep{ExecType::Fill, a, 3, 10, 1'000, 30, 70});
    CHECK(o.find(a)->status == OrderStatus::Uncertain && o.find(a)->cum_qty == 0);
    CHECK(o.view(0).open_buy_qty == 100 && o.stats().uncertain == 1);  // full reservation kept
    // Phase 2 cannot ask the exchange what it missed (Phase 3 adds that): it stays UNCERTAIN.
    o.on_exec_report(Rep{ExecType::Cancelled, a, 4, 70, 0, 30, 0, 100, 1'000});
    CHECK(o.find(a)->status == OrderStatus::Uncertain);

    // The connection dropped: every live order is uncertain, risk keeps its reservation.
    CHECK(o.mark_all_uncertain() == 1);  // a is already uncertain; b becomes so
    CHECK(o.find(b)->status == OrderStatus::Uncertain && o.view(0).open_sell_qty == 50);
    CHECK(!o.request_cancel(b));
    // Later reports consistent with what the OMS has seen resolve it.
    o.on_exec_report(Rep{ExecType::Fill, b, 5, 20, 1'100, 20, 30, 50, 1'100});
    CHECK(o.find(b)->status == OrderStatus::PartiallyFilled && o.find(b)->cum_qty == 20);
    o.on_exec_report(Rep{ExecType::Cancelled, b, 6, 30, 0, 20, 0, 50, 1'100});
    CHECK(o.find(b)->status == OrderStatus::Cancelled && o.view(0).open_sell_qty == 0);
    CHECK(o.open_orders() == 1);  // a: still uncertain
    CHECK(invariants_hold(o));
}

// ---------------------------------------------------------------- engine: cancel / replace

BookConfig no_depth() {
    BookConfig c;
    c.depth_levels = 0;
    return c;
}

// One trading participant on a shared engine: an OMS and a BookGateway session.
struct Client {
    explicit Client(MatchingEngine& e) : gw(e) {}
    OMS                     oms;
    BookGateway             gw;
    std::vector<ExecReport> last;  // reports delivered by the latest pump()

    OrderId send(const OrderIntent& i) {
        const Order& o = oms.on_new_order(i, 0);
        const OrderId id = o.id;
        gw.send_order(o);
        pump();
        return id;
    }
    bool cancel(OrderId id) {
        if (!oms.request_cancel(id)) return false;
        gw.cancel_order(id);
        pump();
        return true;
    }
    bool replace(OrderId id, Qty q, Price px) {
        if (!oms.request_replace(id, q, px)) return false;
        gw.replace_order(id, q, px);
        pump();
        return true;
    }
    void pump() {
        last.clear();
        gw.poll_reports(last);
        for (const ExecReport& r : last) oms.on_exec_report(r);
    }
    const Order& order(OrderId id) const { return *oms.find(id); }
};

void test_engine_cancel_and_cancel_reject() {
    MatchingEngine e(no_depth());
    e.on_tick(tick(1, 995, 1'005));
    Client a(e), b(e);
    const OrderId id = a.send(limit(Side::Buy, 100, 990));
    b.send(limit(Side::Buy, 10, 990));  // b's order 1: same client id, other session
    CHECK(a.order(id).exch_order_id != 0 && a.order(id).exch_order_id != b.order(1).exch_order_id);

    CHECK(a.cancel(id));
    CHECK(a.last.size() == 1 && a.last[0].type == ExecType::Cancelled && a.last[0].leaves_qty == 0);
    CHECK(a.last[0].reason == ExecReason::UserCancel && a.last[0].exch_order_id == a.order(id).exch_order_id);
    CHECK(a.order(id).status == OrderStatus::Cancelled && e.book().orders() == 1);

    // Asked again directly (the OMS would refuse): the exchange says it is too late.
    a.gw.cancel_order(id);
    a.gw.cancel_order(77);  // never seen
    a.pump();
    CHECK(a.last.size() == 2 && a.last[0].type == ExecType::CancelReject && a.last[1].type == ExecType::CancelReject);
    CHECK(a.last[0].reason == ExecReason::TooLateToCancel && a.last[1].reason == ExecReason::UnknownOrder);
    CHECK(a.last[0].response_to == ResponseTo::Cancel && e.stats().cancel_rejects == 2);
    CHECK(a.oms.stats().late_rejects == 1 && a.oms.stats().unknown_order_reports == 1);
    CHECK(invariants_hold(a.oms) && invariants_hold(b.oms));
}

void test_exec_ids_are_unique_and_increasing() {
    MatchingEngine e(no_depth());
    e.on_tick(tick(1, 995, 1'005));
    Client a(e), b(e);
    a.send(limit(Side::Sell, 30, 1'000));
    std::vector<ExecReport> all = a.last;
    b.send(market(Side::Buy, 50));  // trades 30 with a, rest cancelled (no more liquidity)
    all.insert(all.end(), b.last.begin(), b.last.end());
    a.pump();
    all.insert(all.end(), a.last.begin(), a.last.end());
    std::vector<ExecId> ids;
    for (const ExecReport& r : all) ids.push_back(r.exec_id);
    std::sort(ids.begin(), ids.end());
    CHECK(ids.size() == 5 && std::adjacent_find(ids.begin(), ids.end()) == ids.end() && ids.front() > 0);
    CHECK(b.order(1).status == OrderStatus::Cancelled && b.order(1).cum_qty == 30);  // IOC remainder
    CHECK(a.order(1).status == OrderStatus::Filled);
}

void test_replace_keeps_or_loses_time_priority() {
    MatchingEngine e(no_depth());
    e.on_tick(tick(1, 995, 1'005));
    Client a(e), b(e), seller(e);
    const OrderId ia = a.send(limit(Side::Buy, 100, 990));  // first in the queue at 990
    const OrderId ib = b.send(limit(Side::Buy, 100, 990));

    // Quantity down at the same price: keeps its place.
    CHECK(a.replace(ia, 60, 990));
    CHECK(a.last.size() == 1 && a.last[0].type == ExecType::Replaced && a.last[0].leaves_qty == 60);
    CHECK(e.book().depth_at(Side::Buy, 990) == 160);
    seller.send(market(Side::Sell, 50));
    a.pump();
    b.pump();
    CHECK(a.order(ia).cum_qty == 50 && b.order(ib).cum_qty == 0);

    // Quantity up: loses its place, behind b.
    CHECK(a.replace(ia, 120, 990));  // 50 filled, 70 to work
    CHECK(a.order(ia).qty == 120 && a.order(ia).leaves() == 70);
    seller.send(market(Side::Sell, 100));
    a.pump();
    b.pump();
    CHECK(b.order(ib).status == OrderStatus::Filled && a.order(ia).cum_qty == 50);
    CHECK(e.stats().replaces == 2 && invariants_hold(a.oms) && invariants_hold(b.oms));
}

void test_replace_to_a_marketable_price_trades() {
    MatchingEngine e(no_depth());
    e.on_tick(tick(1, 995, 1'005));
    Client maker(e), b(e);
    maker.send(limit(Side::Sell, 50, 1'010));
    const OrderId id = b.send(limit(Side::Buy, 100, 1'000));
    CHECK(b.replace(id, 100, 1'010));
    CHECK(b.last.size() == 2 && b.last[0].type == ExecType::Replaced && b.last[1].type == ExecType::Fill);
    CHECK(b.last[1].last_qty == 50 && b.last[1].last_px == 1'010 && b.last[1].cum_qty == 50);
    const Order& o = b.order(id);
    CHECK(o.status == OrderStatus::PartiallyFilled && o.limit_px == 1'010 && o.leaves() == 50);
    CHECK(e.book().depth_at(Side::Buy, 1'010) == 50);  // the rest rests at the new price
    maker.pump();
    CHECK(maker.order(1).status == OrderStatus::Filled && invariants_hold(b.oms));
}

void test_invalid_replaces_are_rejected() {
    MatchingEngine e(no_depth());
    e.on_tick(tick(1, 995, 1'005));
    Client a(e), seller(e);
    const OrderId id = a.send(limit(Side::Buy, 100, 990));
    seller.send(market(Side::Sell, 40));  // fills 40 of a's order; a has not seen it yet

    // a asks for a total of 40 believing nothing has filled; the exchange has filled 40, so
    // nothing would be left to work: refused. The fill is delivered first, then the reject.
    CHECK(a.replace(id, 40, 990));
    CHECK(a.last.size() == 2 && a.last[0].type == ExecType::Fill && a.last[1].type == ExecType::CancelReject);
    CHECK(a.last[1].reason == ExecReason::InvalidReplace && a.order(id).cum_qty == 40);
    CHECK(!a.oms.request_replace(id, 40, 990));  // now the OMS refuses it itself
    CHECK(a.replace(id, 100, 993));  // not on the 5-paise tick
    CHECK(a.last[0].reason == ExecReason::InvalidPrice && a.last[0].response_to == ResponseTo::Replace);
    const Order& o = a.order(id);
    CHECK(o.status == OrderStatus::PartiallyFilled && o.qty == 100 && o.limit_px == 990);
    CHECK(e.book().depth_at(Side::Buy, 990) == 60);  // untouched in the book too

    seller.send(market(Side::Sell, 60));
    a.pump();
    a.gw.replace_order(id, 200, 990);  // filled: too late
    a.pump();
    CHECK(a.last.size() == 1 && a.last[0].reason == ExecReason::TooLateToCancel);
    CHECK(a.oms.stats().late_rejects == 1 && a.oms.stats().anomalies == 0 && invariants_hold(a.oms));
}

void test_touch_sim_cancel_and_replace() {
    ExchangeSim sim;
    sim.on_tick(tick(1, 995, 1'005));
    OMS o;
    std::vector<ExecReport> buf;
    const auto pump = [&] {
        buf.clear();
        sim.poll_reports(buf);
        for (const ExecReport& r : buf) o.on_exec_report(r);
    };
    const auto send = [&](const OrderIntent& i) {
        const Order& x = o.on_new_order(i, 0);
        const OrderId id = x.id;
        sim.send_order(x);
        pump();
        return id;
    };
    const OrderId a = send(limit(Side::Buy, 100, 990));
    const OrderId b = send(limit(Side::Buy, 100, 980));
    CHECK(o.request_cancel(a));
    sim.cancel_order(a);
    pump();
    CHECK(o.find(a)->status == OrderStatus::Cancelled && sim.resting_orders() == 1);

    CHECK(o.request_replace(b, 150, 1'005));  // now marketable: fills in full at the ask
    sim.replace_order(b, 150, 1'005);
    pump();
    CHECK(buf.size() == 2 && buf[0].type == ExecType::Replaced && buf[1].type == ExecType::Fill);
    CHECK(o.find(b)->status == OrderStatus::Filled && o.find(b)->cum_qty == 150 && buf[1].last_px == 1'005);

    sim.cancel_order(b);
    sim.cancel_order(9);
    pump();
    CHECK(buf.size() == 2 && buf[0].reason == ExecReason::TooLateToCancel && buf[1].reason == ExecReason::UnknownOrder);
    CHECK(o.stats().anomalies == 1 && o.stats().unknown_order_reports == 1 && invariants_hold(o));
}

// ---------------------------------------------------------------- races over real TCP

std::vector<ExecReport> collect(OrderServer& srv, TcpOrderGateway& gw, OMS& oms, std::size_t n) {
    std::vector<ExecReport> out;
    for (int i = 0; i < 1'000 && out.size() < n; ++i) {
        srv.poll(1ms);
        gw.poll_reports(out);
    }
    for (const ExecReport& r : out) oms.on_exec_report(r);
    return out;
}

// The market moves through a resting order while its cancel is still in the socket.
void tcp_cancel_race(FillModel model, Qty qty) {
    OrderServer srv(0, "127.0.0.1", model);
    srv.on_tick(tick(1, 995, 1'005));
    TcpOrderGateway gw("127.0.0.1", srv.port());
    OMS oms;
    const Order& sent = oms.on_new_order(limit(Side::Buy, qty, 990), 0);
    const OrderId id = sent.id;
    gw.send_order(sent);
    CHECK(collect(srv, gw, oms, 1).size() == 1 && oms.find(id)->status == OrderStatus::Working);

    CHECK(oms.request_cancel(id));
    gw.cancel_order(id);
    srv.on_tick(tick(2, 975, 985));  // fills (all or part) before the server reads the cancel
    const auto r = collect(srv, gw, oms, 2);
    CHECK(r.size() >= 2 && r[0].type == ExecType::Fill);
    const Order& o = *oms.find(id);
    if (o.cum_qty == qty) {  // filled before the cancel arrived: CANCEL_REJECT, too late
        CHECK(r.back().type == ExecType::CancelReject && r.back().reason == ExecReason::TooLateToCancel);
        CHECK(o.status == OrderStatus::Filled && oms.stats().late_rejects == 1);
    } else {                 // partly filled: the rest is cancelled
        CHECK(r.back().type == ExecType::Cancelled && o.status == OrderStatus::Cancelled);
        CHECK(oms.stats().cancelled_qty == qty - o.cum_qty);
    }
    CHECK(oms.view(0).open_buy_qty == 0 && oms.stats().anomalies == 0 && oms.stats().duplicate_reports == 0);
    CHECK(invariants_hold(oms));
}

void test_tcp_fill_races_cancel() {
    tcp_cancel_race(FillModel::Touch, 10);     // touch: fills in full -> too late to cancel
    tcp_cancel_race(FillModel::Book, 10);      // book: synthetic depth covers 10 -> too late
    tcp_cancel_race(FillModel::Book, 1'000);   // book: 2 levels x 100 fill, 800 cancelled
}

void test_tcp_replace_round_trip() {
    OrderServer srv(0, "127.0.0.1", FillModel::Book);
    srv.on_tick(tick(1, 995, 1'005));
    TcpOrderGateway gw("127.0.0.1", srv.port());
    OMS oms;
    const Order& sent = oms.on_new_order(limit(Side::Buy, 100, 950), 0);
    gw.send_order(sent);
    collect(srv, gw, oms, 1);
    CHECK(oms.request_replace(1, 80, 955));
    gw.replace_order(1, 80, 955);
    const auto r = collect(srv, gw, oms, 1);
    CHECK(r.size() == 1 && r[0].type == ExecType::Replaced && r[0].order_qty == 80 && r[0].limit_px == 955);
    CHECK(oms.find(1)->qty == 80 && oms.find(1)->limit_px == 955 && oms.find(1)->status == OrderStatus::Working);
    CHECK(srv.stats().replace_requests == 1 && srv.stats().replaces == 1);
}

// ---------------------------------------------------------------- pipeline

// Sends one limit order on the first tick, nothing after.
class OneLimit final : public Strategy {
public:
    explicit OneLimit(OrderIntent i) : intent_(i) {}
    std::optional<OrderIntent> on_market(const MarketState&, const PositionView&) override {
        if (sent_) return std::nullopt;
        sent_ = true;
        return intent_;
    }

private:
    OrderIntent intent_;
    bool        sent_ = false;
};

void test_pipeline_cancel_replace_and_risk() {
    MatchingEngine e(no_depth());
    OneLimit s(limit(Side::Buy, 100, 990));
    RiskLimits lim;
    lim.max_long_qty = lim.max_short_qty = 150;
    Pipeline p(s, lim, std::make_unique<BookGateway>(e));
    p.on_tick(tick(1, 995, 1'005));
    CHECK(p.oms().find(1) && p.oms().find(1)->status == OrderStatus::Working);

    CHECK(!p.replace(1, 200, 990));  // +100 would make the worst case 200 > 150
    CHECK(p.risk().count(RiskResult::LongLimit) == 1 && p.oms().find(1)->qty == 100);
    CHECK(p.replace(1, 150, 995));   // exactly at the limit
    CHECK(p.oms().find(1)->qty == 150 && p.oms().find(1)->limit_px == 995);
    CHECK(p.cancel(1) && p.oms().find(1)->status == OrderStatus::Cancelled);
    CHECK(!p.cancel(1) && !p.replace(1, 50, 995));  // terminal
    CHECK(p.oms().view(0).open_buy_qty == 0 && invariants_hold(p.oms()));
}

void test_pipeline_disconnect_makes_orders_uncertain() {
    auto srv = std::make_unique<OrderServer>(0, "127.0.0.1", FillModel::Book);
    srv->on_tick(tick(1, 995, 1'005));
    PeriodicStrategy s(Side::Buy, 1, 10);  // wants to buy on every tick
    Pipeline p(s, RiskLimits{}, std::make_unique<TcpOrderGateway>("127.0.0.1", srv->port()));
    p.on_tick(tick(1, 995, 1'005));  // a market order goes out
    for (int i = 0; i < 200 && p.oms().open_orders() > 0; ++i) {
        srv->poll(1ms);
        p.poll_reports();
    }
    CHECK(p.oms().find(1) && p.oms().find(1)->status == OrderStatus::Filled);

    p.on_tick(tick(2, 995, 1'005));  // order 2 sent; the exchange goes away before answering
    srv.reset();
    for (int i = 0; i < 200 && !p.disconnected(); ++i) {
        std::this_thread::sleep_for(1ms);
        p.poll_reports();
    }
    CHECK(p.disconnected());
    CHECK(p.oms().find(2) && p.oms().find(2)->status == OrderStatus::Uncertain);
    CHECK(p.oms().view(0).open_buy_qty == 10);  // still counted against risk
    const std::uint64_t orders = p.oms().stats().orders;
    p.on_tick(tick(3, 995, 1'005));  // the strategy still wants to trade: nothing is sent
    CHECK(p.oms().stats().orders == orders && p.settle(50) == 1);
}

// ---------------------------------------------------------------- invariants under load

// Deterministic random workload on a shared book with synthetic depth: new orders, cancels
// and replaces from two participants, ticks in between. After every step the OMS invariants
// must hold, no report may be a duplicate or an anomaly, and in the end both sides agree on
// what traded.
void test_accounting_invariants_random_workload() {
    BookConfig c;
    c.depth_levels = 2;
    c.depth_min_qty = 30;
    MatchingEngine e(c);
    Client a(e), b(e);
    Client* clients[2] = {&a, &b};
    std::uint64_t x = 0x2545'F491'4F6C'DD1Dull;
    const auto rnd = [&x](std::uint64_t n) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        return x % n;
    };
    Price mid = 100'000;
    SeqNum seq = 0;
    e.on_tick(tick(++seq, mid - 5, mid + 5));
    bool ok = true;
    for (int step = 0; step < 3'000 && ok; ++step) {
        Client& cl = *clients[rnd(2)];
        switch (rnd(6)) {
            case 0: {  // the market moves
                mid += (static_cast<Price>(rnd(5)) - 2) * 5;
                e.on_tick(tick(++seq, mid - 5, mid + 5, static_cast<std::uint32_t>(rnd(5'000))));
                break;
            }
            case 1:
            case 2: {  // a new order: mostly limits around the touch, some market / IOC
                const Side side = rnd(2) ? Side::Buy : Side::Sell;
                const Qty qty = 1 + static_cast<Qty>(rnd(120));
                const Price px = mid + (static_cast<Price>(rnd(9)) - 4) * 5;
                if (rnd(5) == 0) {
                    cl.send(market(side, qty));
                } else {
                    cl.send(limit(side, qty, px, rnd(6) == 0 ? TimeInForce::Ioc : TimeInForce::Day));
                }
                break;
            }
            case 3:
            case 4: {  // cancel or replace a random order (the OMS refuses if it is not live)
                const std::size_t n = cl.oms.stats().orders;
                if (n == 0) break;
                const OrderId id = n - rnd(std::min<std::size_t>(n, 6));  // recent orders: often live
                const Order& o = cl.order(id);
                if (rnd(2)) {
                    cl.cancel(id);
                } else {
                    cl.replace(id, o.cum_qty + 1 + static_cast<Qty>(rnd(120)), o.limit_px + (static_cast<Price>(rnd(3)) - 1) * 5);
                }
                break;
            }
            default:  // send a cancel the OMS would refuse, straight to the exchange
                cl.gw.cancel_order(1 + rnd(cl.oms.stats().orders + 3));
                break;
        }
        a.pump();
        b.pump();
        for (const Client* p : clients) {
            ok = ok && invariants_hold(p->oms);
            ok = ok && p->oms.stats().duplicate_reports == 0 && p->oms.stats().uncertain == 0;
            // Only the direct-to-exchange cancels for ids the OMS never sent may be "unknown".
            ok = ok && p->oms.stats().anomalies == p->oms.stats().unknown_order_reports;
        }
    }
    CHECK(ok);
    // Every share the engine says participants traded is in exactly one OMS fill log per side.
    const Qty oms_qty = a.oms.stats().bought_qty + a.oms.stats().sold_qty + b.oms.stats().bought_qty +
                        b.oms.stats().sold_qty;
    const EngineStats& s = e.stats();
    CHECK(oms_qty == s.synthetic_qty + 2 * (s.participant_qty - s.synthetic_qty));
    CHECK(s.replaces > 50 && s.cancels > 50 && s.cancel_rejects > 50);  // the workload did exercise them
    std::printf("  random workload: %llu orders, %llu replaces, %llu cancels, %llu cancel rejects, %lld shares\n",
                static_cast<unsigned long long>(s.orders), static_cast<unsigned long long>(s.replaces),
                static_cast<unsigned long long>(s.cancels), static_cast<unsigned long long>(s.cancel_rejects),
                static_cast<long long>(s.participant_qty));
}

}  // namespace

int main() {
    test_multiple_partial_fills_and_rounding();
    test_pending_cancel_keeps_its_reservation_and_takes_fills();
    test_filled_before_the_cancel_completes();
    test_rejected_replace_keeps_the_old_terms();
    test_accepted_replace_down_and_up();
    test_duplicate_and_unknown_reports();
    test_illegal_transitions_change_nothing();
    test_uncertain_orders();
    test_engine_cancel_and_cancel_reject();
    test_exec_ids_are_unique_and_increasing();
    test_replace_keeps_or_loses_time_priority();
    test_replace_to_a_marketable_price_trades();
    test_invalid_replaces_are_rejected();
    test_touch_sim_cancel_and_replace();
    test_tcp_fill_races_cancel();
    test_tcp_replace_round_trip();
    test_pipeline_cancel_replace_and_risk();
    test_pipeline_disconnect_makes_orders_uncertain();
    test_accounting_invariants_random_workload();
    return check_summary("order_lifecycle");
}
