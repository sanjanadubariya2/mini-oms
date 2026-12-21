#include "thread_gateway.h"

#include <algorithm>
#include <stdexcept>

#include "clock.h"
#include "exchange_sim.h"

namespace oms {

namespace {
std::int64_t stamp(const LatencyRecorder* r) { return r ? mono_ns() : 0; }
}  // namespace

// ---- GatewayPort ------------------------------------------------------------------------

GatewayPort::GatewayPort(GatewayLink& link) : link_(link) {
    for (auto& v : inbox_) v.reserve(1'024);
}

bool GatewayPort::pump() {
    bool any = false;
    GatewayEvent e;
    while (link_.events.try_pop(e)) {
        any = true;
        if (latency_ && e.pushed_ns) latency_->record(Stage::QueueGatewayToOms, mono_ns() - e.pushed_ns);
        if (e.kind == GatewayEvent::Kind::MarkerAck) {
            last_marker_ = e.marker;
            marker_flag_ = true;
            return true;  // let the caller apply what came before it
        }
        const std::size_t s = e.slot;
        if (s >= kMaxSlots || !open_[s] || e.gen != gen_[s]) {
            ++late_events_;  // a pipeline already closed for the day: its OMS no longer exists
            continue;
        }
        if (head_[s] >= inbox_[s].size()) {  // consumed: reuse the storage
            inbox_[s].clear();
            head_[s] = 0;
        }
        inbox_[s].push_back(e);
    }
    return any;
}

void GatewayPort::push(GatewayCmd c) {
    if (latency_) c.pushed_ns = mono_ns();
    std::uint32_t attempt = 0;
    while (!link_.commands.try_push(c)) {
        // Full: the gateway thread may itself be waiting for room in the event ring. Take its
        // events now so it can go on (they are applied later, in order).
        const std::uint64_t before = link_.events.pops();
        pump();
        stashed_ += link_.events.pops() - before;
        if (link_.abort.load(std::memory_order_relaxed)) throw StageAborted();
        backoff(link_.policy, attempt);
    }
    if (link_.policy == WaitPolicy::Block) link_.gateway_bell.ring();
}

void GatewayPort::open_slot(std::size_t slot, std::uint32_t gen) {
    if (slot >= kMaxSlots) throw std::out_of_range("gateway slot");
    gen_[slot] = gen;
    open_[slot] = true;
    inbox_[slot].clear();
    head_[slot] = 0;
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::Open;
    c.slot = static_cast<std::uint8_t>(slot);
    c.gen = gen;
    push(c);
}

void GatewayPort::close_slot(std::size_t slot) {
    if (slot >= kMaxSlots || !open_[slot]) return;
    open_[slot] = false;
    late_events_ += inbox_[slot].size() - std::min(inbox_[slot].size(), head_[slot]);  // never read: counted
    inbox_[slot].clear();
    head_[slot] = 0;
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::Close;
    c.slot = static_cast<std::uint8_t>(slot);
    c.gen = gen_[slot];
    push(c);
}

// ---- QueuedGateway ----------------------------------------------------------------------

QueuedGateway::QueuedGateway(GatewayPort& port, std::size_t slot, std::uint32_t gen, bool remote)
    : port_(port), slot_(slot), gen_(gen), remote_(remote) {
    fds_.reserve(2);
}

void QueuedGateway::push(GatewayCmd c) {
    c.slot = static_cast<std::uint8_t>(slot_);
    c.gen = gen_;
    port_.push(c);
    ++sent_;
}

void QueuedGateway::send_order(const Order& order) {
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::NewOrder;
    c.order = order;
    c.t0_ns = port_.t0();
    push(c);
}

void QueuedGateway::cancel_order(OrderId id) {
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::Cancel;
    c.id = id;
    push(c);
}

void QueuedGateway::replace_order(OrderId id, Qty new_qty, Price new_px) {
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::Replace;
    c.id = id;
    c.qty = new_qty;
    c.px = new_px;
    push(c);
}

void QueuedGateway::reserve(std::size_t orders) {
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::Reserve;
    c.n = orders;
    push(c);
}

void QueuedGateway::request_status(OrderId id) {
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::Status;
    c.id = id;
    push(c);
    ++status_sent_;
}

// The real gateway's count when it last reported, plus the requests sent from here that it
// had not seen yet: exact, whatever is still in flight in either ring.
std::size_t QueuedGateway::status_pending() const {
    return static_cast<std::size_t>(status_pending_g_ + (status_sent_ - status_seen_g_));
}

void QueuedGateway::on_market_tick(const Tick& t) {
    if (remote_) return;  // a remote exchange runs its own market (TcpOrderGateway ignores ticks)
    GatewayCmd c;
    c.kind = GatewayCmd::Kind::MarketTick;
    c.tick = t;
    push(c);
}

// Reports in arrival order. A link change is applied only when nothing has been returned yet
// in this call: the Pipeline applies the reports that came before the change, then looks at
// the link (check_connection), exactly as with a gateway on its own thread.
void QueuedGateway::poll_reports(std::vector<ExecReport>& out) {
    port_.pump();
    std::vector<GatewayEvent>& in = port_.inbox(slot_);
    std::size_t& head = port_.inbox_head(slot_);
    while (head < in.size()) {
        const GatewayEvent& e = in[head];
        if (e.kind == GatewayEvent::Kind::Report) {
            out.push_back(e.report);
            ++head;
            continue;
        }
        if (!out.empty()) break;  // the link changed after these reports: apply it next time
        link_ = e.link;
        status_pending_g_ = e.status_pending;
        status_seen_g_ = e.status_seen;
        ++head;
    }
}

bool QueuedGateway::wait_for_reports(int timeout_ms) {
    GatewayLink& link = port_.link();
    const std::int64_t deadline = mono_ns() + static_cast<std::int64_t>(timeout_ms) * 1'000'000;
    for (;;) {
        // Read `done` before pumping: what it counts was pushed before it was published. It must
        // be this pipeline's generation: a count left by the slot's previous day never matches.
        const std::uint64_t done = link.done[slot_].load(std::memory_order_acquire);
        port_.pump();
        if (!port_.inbox_empty(slot_)) return true;
        if (!remote_ && done == done_word(gen_, sent_)) return false;  // in-process: nothing more can come
        if (remote_ && link_.state != LinkState::Up) return false;  // like TcpOrderGateway: not while down
        const std::int64_t left = deadline - mono_ns();
        if (left <= 0) return false;
        if (link.abort.load(std::memory_order_relaxed)) throw StageAborted();
        const int ms = static_cast<int>(std::min<std::int64_t>(left / 1'000'000 + 1, 100));
        idle_wait(link.policy, *link.oms_bell, fds_, ms, [&] { return !link.events.empty_for_consumer(); });
    }
}

// ---- GatewayHost ------------------------------------------------------------------------

GatewayHost::GatewayHost(GatewayLink& link, GatewayFactory factory, bool remote)
    : link_(link), factory_(std::move(factory)), remote_(remote) {
    reports_.reserve(256);
    fds_.reserve(kMaxSlots + 1);
}

void GatewayHost::emit(GatewayEvent e) {
    if (latency_) e.pushed_ns = mono_ns();
    std::uint32_t attempt = 0;
    while (!link_.events.try_push(e)) {  // the OMS thread drains even while it waits (cycle breaker)
        if (link_.abort.load(std::memory_order_relaxed)) throw StageAborted();
        backoff(link_.policy, attempt);
    }
    if (link_.policy == WaitPolicy::Block && link_.oms_bell) link_.oms_bell->ring();
}

void GatewayHost::drain_slot(std::size_t s) {
    OrderGateway* g = gw_[s].get();
    if (!g) return;
    reports_.clear();
    g->poll_reports(reports_);  // TCP: also heartbeats, liveness and reconnects (service())
    for (const ExecReport& r : reports_) {
        GatewayEvent e;
        e.kind = GatewayEvent::Kind::Report;
        e.slot = static_cast<std::uint8_t>(s);
        e.gen = gen_[s];
        e.report = r;
        emit(e);
    }
    const LinkInfo l = g->link();
    const std::uint64_t pending = g->status_pending();
    if (l.state != last_link_[s].state || l.epoch != last_link_[s].epoch || l.resumed != last_link_[s].resumed ||
        pending != last_pending_[s]) {
        last_link_[s] = l;
        last_pending_[s] = pending;
        GatewayEvent e;
        e.kind = GatewayEvent::Kind::Link;
        e.slot = static_cast<std::uint8_t>(s);
        e.gen = gen_[s];
        e.link = l;
        e.status_pending = pending;
        e.status_seen = status_seen_[s];
        emit(e);
    }
}

void GatewayHost::apply(const GatewayCmd& c) {
    const std::size_t s = c.slot;
    if (s >= kMaxSlots) throw std::out_of_range("gateway slot");
    OrderGateway* g = gw_[s].get();
    switch (c.kind) {
        case GatewayCmd::Kind::Open:
            gw_[s] = factory_ ? factory_() : std::make_unique<ExchangeSim>();  // TCP: connects and logs on
            if (!gw_[s]) throw std::runtime_error("gateway factory returned nothing");
            gen_[s] = c.gen;
            last_link_[s] = LinkInfo{};  // what the QueuedGateway's mirror starts with
            last_pending_[s] = 0;
            status_seen_[s] = 0;
            done_[s] = 0;
            link_.done[s].store(done_word(c.gen, 0), std::memory_order_release);
            drain_slot(s);  // the real link state, if it differs from the default
            return;          // Open is not counted in done (sent before the QueuedGateway existed)
        case GatewayCmd::Kind::Close:
            gw_[s].reset();
            return;
        case GatewayCmd::Kind::Stop:
            return;
        case GatewayCmd::Kind::Marker: {
            GatewayEvent e;
            e.kind = GatewayEvent::Kind::MarkerAck;
            e.marker = c.n;
            emit(e);
            return;
        }
        default:
            break;
    }
    if (!g || c.gen != gen_[s]) throw std::logic_error("gateway command for a closed slot");
    switch (c.kind) {
        case GatewayCmd::Kind::Reserve: g->reserve(static_cast<std::size_t>(c.n)); break;
        case GatewayCmd::Kind::MarketTick: g->on_market_tick(c.tick); break;
        case GatewayCmd::Kind::NewOrder: {
            const std::int64_t t = stamp(latency_);
            g->send_order(c.order);
            ++orders_;
            if (latency_) {
                const std::int64_t sent = mono_ns();
                latency_->record(Stage::GatewaySend, sent - t);
                if (c.t0_ns) latency_->record(Stage::TickToTrade, sent - c.t0_ns);
            }
            break;
        }
        case GatewayCmd::Kind::Cancel: g->cancel_order(c.id); break;
        case GatewayCmd::Kind::Replace: g->replace_order(c.id, c.qty, c.px); break;
        case GatewayCmd::Kind::Status:
            g->request_status(c.id);
            ++status_seen_[s];
            break;
        default: break;
    }
    drain_slot(s);  // in-process: the reports this command caused, now, before the next command
    link_.done[s].store(done_word(gen_[s], ++done_[s]), std::memory_order_release);
}

void GatewayHost::run() {
    GatewayCmd c;
    for (;;) {
        bool work = false;
        for (int budget = 0; budget < 64 && link_.commands.try_pop(c); ++budget) {
            work = true;
            if (latency_ && c.pushed_ns && c.kind != GatewayCmd::Kind::Marker)  // markers are lockstep bookkeeping, not orders
                latency_->record(Stage::QueueOmsToGateway, mono_ns() - c.pushed_ns);
            if (c.kind == GatewayCmd::Kind::Stop) {
                for (auto& g : gw_) g.reset();
                return;
            }
            apply(c);
        }
        if (remote_) {  // TCP: reports arrive on their own; timers too
            for (std::size_t s = 0; s < kMaxSlots; ++s) drain_slot(s);
        }
        if (link_.abort.load(std::memory_order_relaxed)) throw StageAborted();
        if (work) continue;
        fds_.clear();
        for (const auto& g : gw_) {
            if (g && g->fd() >= 0) fds_.push_back(pollfd{g->fd(), POLLIN, 0});
        }
        // Block: wake on a command (doorbell) or socket data; at least every 5 ms for the
        // session timers (heartbeats, reconnect backoff).
        idle_wait(link_.policy, link_.gateway_bell, fds_, 5,
                  [&] { return !link_.commands.empty_for_consumer() || link_.abort.load(std::memory_order_relaxed); });
    }
}

}  // namespace oms
