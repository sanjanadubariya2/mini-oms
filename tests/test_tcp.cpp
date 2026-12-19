// Real TCP on 127.0.0.1: TcpOrderGateway <-> OrderServer, single-threaded.
// The test drives both ends in turn: client sends, server polls, client reads.

#include "check.h"
#include "exchange_sim.h"
#include "order_server.h"
#include "pipeline.h"
#include "strategy.h"
#include "tcp_gateway.h"
#include "time_util.h"

#include <chrono>
#include <memory>
#include <vector>

namespace {

using namespace oms;
using namespace std::chrono_literals;

Tick tick(SeqNum seq, Price bid, Price ask) { return Tick{seq, static_cast<TimestampNs>(seq), bid, ask, (bid + ask) / 2, 100}; }

Order order(OrderId id, Side side, OrderType type, Qty qty, Price limit = 0) {
    Order o;
    o.id = id;
    o.side = side;
    o.type = type;
    o.qty = qty;
    o.limit_px = limit;
    return o;
}

// Lets the server work until the gateway has received `n` reports (or ~1 s).
std::vector<ExecReport> collect(OrderServer& srv, TcpOrderGateway& gw, std::size_t n) {
    std::vector<ExecReport> out;
    for (int i = 0; i < 1'000 && out.size() < n; ++i) {
        srv.poll(1ms);
        gw.poll_reports(out);
    }
    return out;
}

void test_market_order_round_trip() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port());

    gw.send_order(order(1, Side::Buy, OrderType::Market, 10));
    const auto r = collect(srv, gw, 2);
    CHECK(r.size() == 2);
    CHECK(r[0].type == ExecType::Ack && r[0].order_id == 1);
    CHECK(r[1].type == ExecType::Fill && r[1].last_qty == 10 && r[1].last_px == 1005 && r[1].ts_ns == 1);
    CHECK(srv.sessions() == 1 && srv.stats().orders == 1 && srv.stats().fills == 1);
}

void test_resting_order_fills_on_a_later_tick() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port());

    gw.send_order(order(1, Side::Buy, OrderType::Limit, 10, 990));
    CHECK(collect(srv, gw, 1).size() == 1);  // ack only: it rests

    srv.on_tick(tick(2, 975, 985));  // market comes down through the limit
    const auto r = collect(srv, gw, 1);
    CHECK(r.size() == 1 && r[0].type == ExecType::Fill && r[0].last_px == 990 && r[0].ts_ns == 2);
}

void test_sessions_are_independent() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway a("127.0.0.1", srv.port());
    TcpOrderGateway b("127.0.0.1", srv.port());

    a.send_order(order(1, Side::Buy, OrderType::Market, 10));  // same id in both sessions
    b.send_order(order(1, Side::Sell, OrderType::Market, 20));
    const auto ra = collect(srv, a, 2);
    const auto rb = collect(srv, b, 2);
    CHECK(srv.sessions() == 2);
    CHECK(ra.size() == 2 && ra[1].last_qty == 10 && ra[1].last_px == 1005);
    CHECK(rb.size() == 2 && rb[1].last_qty == 20 && rb[1].last_px == 995);
}

void test_disconnect_closes_the_session() {
    OrderServer srv(0);
    {
        TcpOrderGateway gw("127.0.0.1", srv.port());
        for (int i = 0; i < 100 && srv.sessions() == 0; ++i) srv.poll(1ms);
        CHECK(srv.sessions() == 1);
    }
    for (int i = 0; i < 100 && srv.sessions() == 1; ++i) srv.poll(1ms);
    CHECK(srv.sessions() == 0 && srv.stats().sessions_closed == 1);
}

void test_garbage_drops_the_session() {
    OrderServer srv(0);
    TcpSocket raw = TcpSocket::connect("127.0.0.1", srv.port());
    const OeHeader nonsense{3, OeType::NewOrder, kOeVersion};  // length shorter than a header
    raw.send_all(&nonsense, sizeof nonsense);
    for (int i = 0; i < 100 && srv.stats().protocol_errors == 0; ++i) srv.poll(1ms);
    CHECK(srv.stats().protocol_errors == 1 && srv.sessions() == 0);
}

void test_connect_refused() {
    std::uint16_t port;
    { port = OrderServer(0).port(); }  // a port that was free a moment ago, now closed
    CHECK_THROWS(TcpOrderGateway("127.0.0.1", port));
}

// The shared book: two TCP sessions trade with each other. No synthetic depth, so the only
// liquidity is what the sessions themselves post.
void test_sessions_share_one_book() {
    BookConfig c;
    c.depth_levels = 0;
    OrderServer srv(0, "127.0.0.1", FillModel::Book, c);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway maker("127.0.0.1", srv.port());
    TcpOrderGateway taker("127.0.0.1", srv.port());

    maker.send_order(order(1, Side::Sell, OrderType::Limit, 100, 1'000));
    CHECK(collect(srv, maker, 1).size() == 1);  // ACK: it rests
    taker.send_order(order(1, Side::Buy, OrderType::Market, 60));  // same client id, other session
    const auto rt = collect(srv, taker, 2);
    const auto rm = collect(srv, maker, 1);
    CHECK(rt.size() == 2 && rt[1].type == ExecType::Fill && rt[1].last_qty == 60 && rt[1].last_px == 1'000);
    CHECK(rt[1].leaves_qty == 0);
    CHECK(rm.size() == 1 && rm[0].type == ExecType::Fill && rm[0].last_qty == 60 && rm[0].leaves_qty == 40);

    // More than is left: 40 fill, the other 60 of the market order is cancelled (IOC).
    taker.send_order(order(2, Side::Buy, OrderType::Market, 100));
    const auto r2 = collect(srv, taker, 3);
    CHECK(r2.size() == 3 && r2[1].last_qty == 40 && r2[2].type == ExecType::Cancelled && r2[2].last_qty == 60);
    CHECK(r2[2].reason == ExecReason::IocRemainder);
    CHECK(srv.engine() && srv.engine()->book().orders() == 0);
}

void test_disconnect_cancels_resting_orders() {
    BookConfig c;
    c.depth_levels = 0;
    OrderServer srv(0, "127.0.0.1", FillModel::Book, c);
    srv.on_tick(tick(1, 995, 1005));
    {
        TcpOrderGateway gw("127.0.0.1", srv.port());
        gw.send_order(order(1, Side::Buy, OrderType::Limit, 10, 990));
        gw.send_order(order(2, Side::Sell, OrderType::Limit, 10, 1'010));
        CHECK(collect(srv, gw, 2).size() == 2);
        CHECK(srv.engine()->book().orders() == 2);
    }
    for (int i = 0; i < 100 && srv.sessions() == 1; ++i) srv.poll(1ms);
    CHECK(srv.sessions() == 0 && srv.engine()->book().orders() == 0);
}

// A TWAP day over TCP gives exactly the in-process result when the server answers every
// order before the next tick (no latency), and settle() leaves nothing open. Checked for
// both fill models: touch (in-process ExchangeSim) and book (in-process MatchingEngine).
void check_pipeline_over_tcp_matches_in_process(FillModel model) {
    constexpr std::int64_t kMidnight = 1'796'841'000;
    std::vector<Tick> day;
    SeqNum seq = 1;
    for (std::int32_t s = 9 * 3600 + 15 * 60; s < 11 * 3600; s += 60) {
        const Price last = 100'000 + 5 * static_cast<Price>(seq % 7);
        day.push_back(Tick{seq++, (kMidnight + s) * kNsPerSec, last - 5, last + 5, last, 1'000});
    }
    const auto schedule = build_schedule(1'200, 9 * 3600 + 30 * 60, 600, std::vector<Qty>(6, 1));
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 1'200;
    BookConfig book;
    book.depth_min_qty = 40;  // thin enough that 200-share children sweep levels

    std::unique_ptr<MatchingEngine> engine;
    std::unique_ptr<OrderGateway> local_gw = std::make_unique<ExchangeSim>();
    if (model == FillModel::Book) {
        engine = std::make_unique<MatchingEngine>(book);
        local_gw = std::make_unique<BookGateway>(*engine);
    }
    ScheduleStrategy local_strategy(Side::Buy, schedule, 10 * 3600 + 30 * 60, 1'000);
    Pipeline local(local_strategy, limits, std::move(local_gw));
    local.run(day);

    OrderServer srv(0, "127.0.0.1", model, book);
    ScheduleStrategy remote_strategy(Side::Buy, schedule, 10 * 3600 + 30 * 60, 1'000);
    Pipeline remote(remote_strategy, limits, std::make_unique<TcpOrderGateway>("127.0.0.1", srv.port()));
    for (const Tick& t : day) {
        srv.on_tick(t);
        const auto before = remote.oms().stats().orders;
        remote.on_tick(t);
        srv.poll(remote.oms().stats().orders > before ? 50ms : 0ms);  // answer before the next tick
    }
    CHECK(remote.settle(1'000) == 0);

    const OmsStats& a = local.oms().stats();
    const OmsStats& b = remote.oms().stats();
    CHECK(a.bought_qty == 1'200 && b.bought_qty == 1'200);
    CHECK(a.orders == b.orders && a.buy_notional == b.buy_notional);
    CHECK(a.fills == b.fills && a.cancels == b.cancels);
    CHECK(b.anomalies == 0 && remote.oms().late_fill_orders() == 0);
    if (model == FillModel::Book) CHECK(b.fills > b.orders);  // children really split across levels
}

void test_pipeline_over_tcp_matches_in_process() {
    check_pipeline_over_tcp_matches_in_process(FillModel::Touch);
    check_pipeline_over_tcp_matches_in_process(FillModel::Book);
}

}  // namespace

int main() {
    test_market_order_round_trip();
    test_resting_order_fills_on_a_later_tick();
    test_sessions_are_independent();
    test_disconnect_closes_the_session();
    test_garbage_drops_the_session();
    test_connect_refused();
    test_sessions_share_one_book();
    test_disconnect_cancels_resting_orders();
    test_pipeline_over_tcp_matches_in_process();
    return check_summary("tcp");
}
