// Phase 3: the order-session layer over real TCP on 127.0.0.1, single-threaded.
// Each test drives both ends in turn (server poll, client poll) so interleavings are exact.
//
// The property every test checks in the end: no order is silently duplicated at the
// exchange, and no execution is counted twice (or lost) by the OMS.

#include "check.h"
#include "order_server.h"
#include "oms.h"
#include "pipeline.h"
#include "strategy.h"
#include "tcp.h"
#include "tcp_gateway.h"
#include "time_util.h"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

namespace {

using namespace oms;
using namespace std::chrono_literals;

Tick tick(SeqNum seq, Price bid, Price ask) { return Tick{seq, static_cast<TimestampNs>(seq), bid, ask, (bid + ask) / 2, 100}; }

OrderIntent intent(Side side, OrderType type, Qty qty, Price limit = 0) {
    OrderIntent i;
    i.side = side;
    i.type = type;
    i.qty = qty;
    i.limit_px = limit;
    return i;
}

SessionConfig session(std::uint64_t key, std::uint32_t heartbeat_ms = 0) {
    SessionConfig c;
    c.session_key = key;
    c.heartbeat_ms = heartbeat_ms;
    c.block_on_logon = false;  // the test pumps both ends
    c.backoff_initial_ms = 1;
    c.backoff_max_ms = 4;
    c.max_attempts = 5;
    c.logon_timeout_ms = 500;
    return c;
}

// Pumps server and client until done() (or ~2 s). Reports go to `out`.
template <typename Done>
bool pump(OrderServer& srv, TcpOrderGateway& gw, std::vector<ExecReport>& out, Done done) {
    for (int i = 0; i < 2'000; ++i) {
        if (done()) return true;
        srv.poll(1ms);
        gw.poll_reports(out);
    }
    return done();
}

bool up(const TcpOrderGateway& gw) { return gw.link().state == LinkState::Up; }

void apply_all(OMS& oms, const std::vector<ExecReport>& rs) {
    for (const ExecReport& r : rs) oms.on_exec_report(r);
}

// ---------------------------------------------------------------- logon

void test_logon_new_session() {
    OrderServer srv(0);
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(7));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    CHECK(gw.link().epoch == 1 && gw.link().resumed);
    CHECK(gw.last_ack().status == LogonStatus::New && gw.last_ack().instance_id == srv.instance_id());
    CHECK(srv.stats().logons == 1 && srv.known_sessions() == 1 && out.empty());
}

void test_zero_session_key_is_refused() {
    OrderServer srv(0);
    CHECK_THROWS(TcpOrderGateway("127.0.0.1", srv.port(), session(0)));
}

void test_backoff_is_bounded_and_deterministic() {
    SessionConfig c;
    c.backoff_initial_ms = 50;
    c.backoff_max_ms = 400;
    CHECK(TcpOrderGateway::backoff_ms(c, 0) == 50);
    CHECK(TcpOrderGateway::backoff_ms(c, 1) == 100);
    CHECK(TcpOrderGateway::backoff_ms(c, 3) == 400);
    CHECK(TcpOrderGateway::backoff_ms(c, 30) == 400);  // no overflow, stays capped
}

// ---------------------------------------------------------------- disconnect races

// The order reached the exchange and filled; the connection dropped before the client read
// the ACK and FILL. Reconnecting replays both; the OMS counts the fill exactly once.
void test_disconnect_after_fill_before_report() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(11));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));

    OMS oms;
    const Order& o = oms.on_new_order(intent(Side::Buy, OrderType::Market, 10), 1);
    gw.send_order(o);
    srv.poll(20ms);  // the exchange fills it and writes ACK + FILL to the socket...
    CHECK(srv.stats().fills == 1);
    gw.drop_connection();  // ...which the client never reads
    CHECK(gw.link().state == LinkState::Down);
    CHECK(oms.mark_all_uncertain() == 1);

    CHECK(pump(srv, gw, out, [&] { return up(gw) && out.size() >= 2; }));
    CHECK(gw.link().epoch == 2 && gw.link().resumed && gw.stats().reconnects == 1);
    CHECK(gw.last_ack().status == LogonStatus::Resumed && gw.last_ack().replayed == 2);
    apply_all(oms, out);
    const Order* r = oms.find(1);
    CHECK(r && r->status == OrderStatus::Filled && r->cum_qty == 10);
    CHECK(oms.stats().bought_qty == 10 && oms.fills().size() == 1);
    CHECK(oms.uncertain_orders() == 0 && oms.check_invariants());

    // The same reports again (a second replay, or a duplicate on the wire): ignored.
    apply_all(oms, out);
    CHECK(oms.stats().bought_qty == 10 && oms.stats().duplicate_reports == 2);
}

// Part of the replay was already seen: the exchange resends only what is after last_exec_id.
void test_replay_starts_after_last_seen_exec_id() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(12));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    OMS oms;
    gw.send_order(oms.on_new_order(intent(Side::Buy, OrderType::Limit, 10, 990), 1));  // rests
    CHECK(pump(srv, gw, out, [&] { return out.size() == 1; }));  // ACK read
    apply_all(oms, out);
    out.clear();
    const ExecId seen = gw.last_exec_id();
    gw.drop_connection();
    srv.on_tick(tick(2, 975, 985));  // fills while the client is away... or was it cancelled first?
    oms.mark_all_uncertain();
    CHECK(pump(srv, gw, out, [&] { return up(gw) && gw.link().epoch == 2; }));
    for (const ExecReport& r : out) CHECK(r.exec_id > seen);
    apply_all(oms, out);
    // Whichever came first at the exchange (cancel-on-disconnect, or the fill), the OMS now
    // agrees with it, and with the exchange's own counters.
    const Order* r = oms.find(1);
    CHECK(r && r->is_terminal() && oms.uncertain_orders() == 0);
    CHECK(static_cast<std::uint64_t>(oms.fills().size()) == srv.stats().fills);
    CHECK(oms.check_invariants());
}

// The order was written to the socket and the connection dropped before any ACK. TCP
// delivered the bytes before the FIN, so the exchange did get it: the replay says so.
void test_disconnect_before_ack_order_reached_exchange() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(13));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    OMS oms;
    gw.send_order(oms.on_new_order(intent(Side::Buy, OrderType::Limit, 10, 990), 1));
    gw.drop_connection();  // before the server even polled
    oms.mark_all_uncertain();
    CHECK(pump(srv, gw, out, [&] { return up(gw) && out.size() >= 2; }));
    apply_all(oms, out);
    // The exchange took it (ACK), then cancelled it when the session dropped.
    CHECK(out[0].type == ExecType::Ack && out[1].type == ExecType::Cancelled);
    CHECK(srv.stats().cod_cancels == 1);
    CHECK(oms.find(1)->status == OrderStatus::Cancelled && oms.uncertain_orders() == 0);
}

// The order never left: the link was already down. It is not queued or resent; a STATUS
// request after reconnecting gets NOT_RECEIVED and the OMS rejects it.
void test_order_sent_while_down_is_never_resent() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(14));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    OMS oms;
    gw.drop_connection();
    gw.send_order(oms.on_new_order(intent(Side::Buy, OrderType::Market, 10), 1));
    CHECK(gw.stats().sent_while_down == 1);
    oms.mark_all_uncertain();
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    CHECK(out.empty() && srv.stats().orders == 0);  // reconnecting sent nothing by itself
    gw.request_status(1);
    CHECK(gw.status_pending() == 1);
    CHECK(pump(srv, gw, out, [&] { return out.size() == 1; }));
    CHECK(gw.status_pending() == 0);
    CHECK(out[0].type == ExecType::Status && out[0].reason == ExecReason::NotReceived);
    apply_all(oms, out);
    CHECK(oms.find(1)->status == OrderStatus::Rejected && oms.stats().not_received == 1);
    CHECK(srv.stats().orders == 0 && srv.stats().fills == 0);
}

// A STATUS answer for an order that is live at the exchange.
void test_status_of_a_resting_order() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(15));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    OMS oms;
    gw.send_order(oms.on_new_order(intent(Side::Buy, OrderType::Limit, 10, 990), 1));
    CHECK(pump(srv, gw, out, [&] { return out.size() == 1; }));
    apply_all(oms, out);
    out.clear();
    oms.mark_all_uncertain();  // pretend we lost track
    gw.request_status(1);
    CHECK(pump(srv, gw, out, [&] { return out.size() == 1; }));
    CHECK(out[0].type == ExecType::Status && out[0].leaves_qty == 10 && out[0].cum_qty == 0);
    apply_all(oms, out);
    CHECK(oms.find(1)->status == OrderStatus::Working && oms.stats().reconciled == 1);
}

// ---------------------------------------------------------------- duplicates

void test_exchange_refuses_duplicate_client_order_ids() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(21));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    OMS oms;
    const Order o = oms.on_new_order(intent(Side::Buy, OrderType::Market, 10), 1);
    gw.send_order(o);
    gw.send_order(o);  // the same ClOrdID again
    CHECK(pump(srv, gw, out, [&] { return out.size() == 3; }));
    apply_all(oms, out);
    CHECK(srv.stats().duplicate_orders == 1 && srv.stats().fills == 1);
    CHECK(oms.stats().bought_qty == 10 && oms.stats().duplicate_submission_rejects == 1);

    // ...and across a reconnect: a blind resubmission is refused too.
    gw.drop_connection();
    out.clear();
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    gw.send_order(o);
    CHECK(pump(srv, gw, out, [&] { return srv.stats().duplicate_orders == 2 && !out.empty(); }));
    apply_all(oms, out);
    CHECK(srv.stats().fills == 1 && oms.stats().bought_qty == 10 && oms.check_invariants());
}

// Anonymous (pre-Phase 3) sessions keep the old behaviour: no dedup, no replay.
void test_anonymous_session_still_works() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port());
    Order o;
    o.id = 1;
    o.qty = 10;
    gw.send_order(o);
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return out.size() == 2; }));
    CHECK(srv.known_sessions() == 1 && srv.stats().logons == 0);
}

// ---------------------------------------------------------------- liveness

// The exchange stops answering (hung, not closed): TCP says nothing, heartbeats notice.
void test_client_detects_silent_exchange() {
    OrderServer srv(0);
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(31, 20));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    const auto t0 = std::chrono::steady_clock::now();
    while (up(gw) && std::chrono::steady_clock::now() - t0 < 1s) {
        gw.poll_reports(out);  // the server is not polled: it is "hung"
        std::this_thread::sleep_for(2ms);
    }
    const auto waited = std::chrono::steady_clock::now() - t0;
    CHECK(gw.stats().dead_peer == 1 && !up(gw));
    CHECK(waited >= 55ms && waited < 500ms);  // 3 intervals of 20 ms, plus scheduling slack
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));  // the exchange wakes up: back
    CHECK(gw.link().resumed);
}

// The client stops sending: the exchange drops it and cancels its resting orders.
void test_exchange_detects_silent_client() {
    OrderServer srv(0);
    srv.on_tick(tick(1, 995, 1005));
    TcpOrderGateway gw("127.0.0.1", srv.port(), session(32, 20));
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));
    OMS oms;
    gw.send_order(oms.on_new_order(intent(Side::Buy, OrderType::Limit, 10, 990), 1));
    CHECK(pump(srv, gw, out, [&] { return out.size() == 1; }));
    for (int i = 0; i < 200 && srv.stats().dead_peers == 0; ++i) srv.poll(2ms);  // client silent
    CHECK(srv.stats().dead_peers == 1 && srv.sessions() == 0 && srv.stats().cod_cancels == 1);
    CHECK(srv.stats().heartbeats_sent >= 1);
}

// The exchange is gone for good: bounded attempts, then Failed. No busy loop, no hang.
void test_reconnect_gives_up_after_max_attempts() {
    auto srv = std::make_unique<OrderServer>(0);
    TcpOrderGateway gw("127.0.0.1", srv->port(), session(33));
    std::vector<ExecReport> out;
    CHECK(pump(*srv, gw, out, [&] { return up(gw); }));
    srv.reset();
    const auto t0 = std::chrono::steady_clock::now();
    while (gw.link().state != LinkState::Failed && std::chrono::steady_clock::now() - t0 < 2s) {
        gw.poll_reports(out);
        std::this_thread::sleep_for(1ms);
    }
    CHECK(gw.link().state == LinkState::Failed);
    CHECK(gw.stats().failed_attempts == 5);  // max_attempts
    CHECK(!gw.wait_for_reports(10));
}

// ---------------------------------------------------------------- exchange restart

// The exchange restarted and lost its state. Logging on with a resume point gets
// UNKNOWN_SESSION: nothing can be reconciled, and the pipeline halts instead of guessing.
void test_exchange_restart_fails_reconciliation() {
    auto srv = std::make_unique<OrderServer>(0);
    const std::uint16_t port = srv->port();
    srv->on_tick(tick(1, 995, 1005));
    auto owned = std::make_unique<TcpOrderGateway>("127.0.0.1", port, session(41));
    TcpOrderGateway& gw = *owned;
    std::vector<ExecReport> out;
    CHECK(pump(*srv, gw, out, [&] { return up(gw); }));

    PeriodicStrategy strategy(Side::Buy, 1, 10);
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 1'000;
    Pipeline p(strategy, limits, std::move(owned));
    p.on_tick(tick(1, 995, 1005));  // sends a limit/market order
    for (int i = 0; i < 50 && p.oms().stats().acks == 0; ++i) {
        srv->poll(1ms);
        p.poll_reports();
    }
    CHECK(p.oms().stats().orders == 1 && gw.last_exec_id() > 0);

    srv.reset();  // crash
    srv = std::make_unique<OrderServer>(port);  // a fresh exchange on the same port
    srv->on_tick(tick(2, 995, 1005));
    for (int i = 0; i < 500 && p.phase() != LinkPhase::Failed; ++i) {
        srv->poll(1ms);
        p.on_tick(tick(static_cast<SeqNum>(3 + i), 995, 1005));
    }
    CHECK(p.phase() == LinkPhase::Failed);
    CHECK(gw.last_ack().status == LogonStatus::UnknownSession && !gw.link().resumed);
    CHECK(srv->stats().orders == 0);  // nothing was resubmitted to the new exchange
    CHECK(p.oms().stats().orders == 1);  // and no new orders either
}

// ---------------------------------------------------------------- the whole pipeline

// A TWAP-like run with the link dropped twice mid-run, once right after the exchange filled
// an order. The pipeline reconciles each time and goes on; the OMS and the exchange agree.
void test_pipeline_reconciles_and_resumes() {
    constexpr std::int64_t kMidnight = 1'796'841'000;
    OrderServer srv(0);
    auto owned = std::make_unique<TcpOrderGateway>("127.0.0.1", srv.port(), session(51));
    TcpOrderGateway& gw = *owned;
    std::vector<ExecReport> out;
    CHECK(pump(srv, gw, out, [&] { return up(gw); }));

    const auto schedule = build_schedule(1'200, 9 * 3600 + 30 * 60, 600, std::vector<Qty>(6, 1));
    ScheduleStrategy strategy(Side::Buy, schedule, 10 * 3600 + 30 * 60, 1'000);
    RiskLimits limits;
    limits.max_long_qty = limits.max_short_qty = 1'200;
    Pipeline p(strategy, limits, std::move(owned));
    SeqNum seq = 1;
    int drops = 0;
    for (std::int32_t s = 9 * 3600 + 15 * 60; s < 11 * 3600; s += 60) {
        const Price last = 100'000 + 5 * static_cast<Price>(seq % 7);
        const Tick t{seq++, (kMidnight + s) * kNsPerSec, last - 5, last + 5, last, 1'000};
        srv.on_tick(t);
        const auto before = p.oms().stats().orders;
        p.on_tick(t);
        srv.poll(5ms);  // the exchange answers (fills, writes reports)
        const bool sent = p.oms().stats().orders > before;
        if (sent && ((drops == 0 && seq >= 30) || (drops == 1 && seq >= 60))) {
            gw.drop_connection();  // the reports just written are never read
            ++drops;
        }
        for (int i = 0; i < 5; ++i) {  // let reconnect/logon/status complete between ticks
            srv.poll(1ms);
            p.poll_reports();
        }
    }
    CHECK(p.settle(500) == 0);
    const OmsStats& st = p.oms().stats();
    CHECK(drops == 2);
    CHECK(p.phase() == LinkPhase::Live);
    CHECK(p.recovery().outages == 2 && p.recovery().reconciliations == 2);
    CHECK(st.fills == srv.stats().fills);  // nothing lost, nothing counted twice
    CHECK(st.orders == srv.stats().orders);  // and nothing sent twice
    CHECK(srv.stats().duplicate_orders == 0);
    CHECK(st.anomalies == 0 && p.oms().check_invariants());
    CHECK(st.bought_qty == 1'200);  // TWAP caught up after each outage
}

// ---------------------------------------------------------------- partial I/O

// A fake kernel: scripted results for send()/recv(), to hit EINTR, EAGAIN and short writes.
struct FakeKernel {
    static std::vector<unsigned char> wire;
    static std::vector<long> send_script;  // >0 bytes to take, -EINTR, -EAGAIN; empty = take all
    static std::vector<long> recv_script;  // >0 bytes to deliver, -EINTR, -EAGAIN, 0 = EOF
    static std::size_t s_at, r_at;
    static long send(int, const void* p, std::size_t n) {
        const long step = s_at < send_script.size() ? send_script[s_at++] : static_cast<long>(n);
        if (step < 0) {
            errno = static_cast<int>(-step);
            return -1;
        }
        const std::size_t k = std::min<std::size_t>(n, static_cast<std::size_t>(step));
        const auto* b = static_cast<const unsigned char*>(p);
        wire.insert(wire.end(), b, b + k);
        return static_cast<long>(k);
    }
    static long recv(int, void* p, std::size_t n) {
        const long step = r_at < recv_script.size() ? recv_script[r_at++] : -EAGAIN;
        if (step < 0) {
            errno = static_cast<int>(-step);
            return -1;
        }
        const std::size_t k = std::min<std::size_t>(n, static_cast<std::size_t>(step));
        std::memset(p, 'x', k);
        return static_cast<long>(k);
    }
};
std::vector<unsigned char> FakeKernel::wire;
std::vector<long> FakeKernel::send_script;
std::vector<long> FakeKernel::recv_script;
std::size_t FakeKernel::s_at = 0;
std::size_t FakeKernel::r_at = 0;
const IoOps kFake{&FakeKernel::send, &FakeKernel::recv};

void test_partial_writes_eintr_eagain() {
    TcpSocket listener = TcpSocket::listen("127.0.0.1", 0);
    BufferedConn c(TcpSocket::connect("127.0.0.1", listener.local_port()), 64, &kFake);
    FakeKernel::wire.clear();
    FakeKernel::send_script = {-EINTR, 3, -EAGAIN, 5, -EAGAIN, -EINTR};
    FakeKernel::s_at = 0;
    std::vector<unsigned char> msg(40);
    for (std::size_t i = 0; i < msg.size(); ++i) msg[i] = static_cast<unsigned char>(i);
    CHECK(c.write(msg.data(), msg.size()));  // EINTR retried, 3 bytes, then EAGAIN: rest queued
    CHECK(c.queued() == 37 && c.wants_write() && (c.poll_events() & POLLOUT));
    CHECK(c.flush() && c.queued() == 32);   // 5 bytes, EAGAIN
    CHECK(c.flush() && c.queued() == 0);    // EINTR retried, then everything
    CHECK(FakeKernel::wire == msg);         // every byte once, in order
    CHECK(c.stats().interrupted == 2 && c.stats().would_block == 2 && c.stats().partial_writes >= 2);

    // A peer that stops reading: the queue limit (64 B) closes it instead of growing forever.
    FakeKernel::send_script = std::vector<long>(100, -EAGAIN);
    FakeKernel::s_at = 0;
    CHECK(c.write(msg.data(), msg.size()));   // 40 queued
    CHECK(!c.write(msg.data(), msg.size()));  // 80 > 64: slow consumer
    CHECK(c.closed() && c.fd() == -1);
}

void test_partial_reads_and_eof() {
    TcpSocket listener = TcpSocket::listen("127.0.0.1", 0);
    BufferedConn c(TcpSocket::connect("127.0.0.1", listener.local_port()), 1 << 20, &kFake);
    FakeKernel::recv_script = {-EINTR, 4, 3, -EAGAIN, 2, 0};
    FakeKernel::r_at = 0;
    std::vector<unsigned char> in;
    CHECK(c.read(in) == 7 && !c.closed());  // EINTR retried; stops at EAGAIN
    CHECK(c.read(in) == 2 && c.closed());   // data, then EOF: the data still counts
    CHECK(in.size() == 9 && c.stats().interrupted == 1);
}

}  // namespace

int main() {
    test_logon_new_session();
    test_zero_session_key_is_refused();
    test_backoff_is_bounded_and_deterministic();
    test_disconnect_after_fill_before_report();
    test_replay_starts_after_last_seen_exec_id();
    test_disconnect_before_ack_order_reached_exchange();
    test_order_sent_while_down_is_never_resent();
    test_status_of_a_resting_order();
    test_exchange_refuses_duplicate_client_order_ids();
    test_anonymous_session_still_works();
    test_client_detects_silent_exchange();
    test_exchange_detects_silent_client();
    test_reconnect_gives_up_after_max_attempts();
    test_exchange_restart_fails_reconciliation();
    test_pipeline_reconciles_and_resumes();
    test_partial_writes_eintr_eagain();
    test_partial_reads_and_eof();
    return check_summary("session_recovery");
}
