#include "order_server.h"

#include "clock.h"

#include <poll.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace oms {

namespace {
constexpr std::int64_t kNsPerMs = 1'000'000;
constexpr std::size_t kMaxDenseId = 1u << 22;  // client ids below this are tracked in a flat array
}  // namespace

OrderServer::OrderServer(std::uint16_t port, const std::string& bind_ip, FillModel model, const BookConfig& book)
    : OrderServer(port, [&] {
          OrderServerConfig c;
          c.bind_ip = bind_ip;
          c.model = model;
          c.book = book;
          return c;
      }()) {}

OrderServer::OrderServer(std::uint16_t port, const OrderServerConfig& config)
    : listener_(TcpSocket::listen(config.bind_ip, port)),
      model_(config.model),
      config_(config),
      instance_id_(config.instance_id != 0
                       ? config.instance_id
                       : (static_cast<std::uint64_t>(mono_ns()) ^ (static_cast<std::uint64_t>(::getpid()) << 40))) {
    if (model_ == FillModel::Book) engine_ = std::make_unique<MatchingEngine>(config.book);
    reports_.reserve(256);
    out_.reserve(4'096);
}

// ---------------------------------------------------------------- market

void OrderServer::on_tick(const Tick& t) {
    last_tick_ = t;
    has_tick_ = true;
    if (engine_) {
        engine_->on_tick(t);  // may fill resting orders of any session
    } else {
        for (auto& r : recs_) r->sim->on_tick(t);
    }
    flush_all();
    remove_closed();
}

// ---------------------------------------------------------------- event loop

void OrderServer::poll(std::chrono::nanoseconds timeout) {
    fds_.clear();
    append_fds(fds_);
    const auto ns = std::max<std::int64_t>(0, timeout.count());
    const timespec ts{static_cast<time_t>(ns / 1'000'000'000), static_cast<long>(ns % 1'000'000'000)};
    const int n = ::ppoll(fds_.data(), fds_.size(), &ts, nullptr);  // like poll, with sub-ms timeouts
    if (n < 0) {
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "ppoll");
        for (pollfd& p : fds_) p.revents = 0;  // interrupted: still run the timers below
    }
    handle(fds_.data(), fds_.size());
}

void OrderServer::append_fds(std::vector<pollfd>& fds) const {
    fds.push_back(pollfd{listener_.fd(), POLLIN, 0});
    for (const auto& c : conns_) fds.push_back(pollfd{c->link.fd(), c->link.poll_events(), 0});
}

void OrderServer::handle(const pollfd* fds, std::size_t n) {
    // Existing connections first (fds[1..]), then new ones. conns_ is unchanged since append_fds.
    for (std::size_t i = 1; i < n && i - 1 < conns_.size(); ++i) {
        Conn& c = *conns_[i - 1];
        if (fds[i].revents & POLLOUT) c.link.flush();
        if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) handle_readable(c);
    }
    if (n > 0 && (fds[0].revents & POLLIN)) accept_all();
    timers();
    remove_closed();
}

void OrderServer::accept_all() {
    const IoOps* io = config_.io ? config_.io : &real_io();
    while (auto s = listener_.accept()) {
        auto c = std::make_unique<Conn>(BufferedConn(std::move(*s), config_.max_queued, io));
        c->last_rx_ns = c->last_tx_ns = mono_ns();
        conns_.push_back(std::move(c));
        ++stats_.sessions_opened;
    }
}

void OrderServer::handle_readable(Conn& c) {
    if (c.dead) return;
    c.rx.clear();
    if (c.link.read(c.rx) > 0) {
        c.last_rx_ns = mono_ns();
        c.decoder.feed(c.rx.data(), c.rx.size());
    }
    try {
        while (const auto m = c.decoder.next()) on_message(c, *m);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "order session: protocol error (%s), disconnecting\n", e.what());
        ++stats_.protocol_errors;
        c.dead = true;
    }
    if (c.link.closed()) c.dead = true;  // peer gone; whatever it sent before going was processed above
    if (engine_) {
        flush_all();  // the order may have filled other sessions' resting orders
    } else if (c.rec) {
        flush(*c.rec);
    }
}

void OrderServer::on_message(Conn& c, const MsgView& m) {
    const bool first = !c.spoke;
    c.spoke = true;
    if (m.type == OeType::Logon) {
        if (!first) throw std::runtime_error("Logon after the first message");
        return on_logon(c, decode_logon(m));
    }
    if (m.type == OeType::Heartbeat) return;  // its arrival already refreshed last_rx
    if (first) {  // no Logon: an anonymous session, as before Phase 3
        SessionRec& r = new_session(0, true);
        r.conn = &c;
        c.rec = &r;
    }
    if (c.rec == nullptr) throw std::runtime_error("no session (the logon was refused)");
    SessionRec& rec = *c.rec;

    switch (m.type) {
        case OeType::NewOrder: {
            const Order o = decode_new_order(m);
            ++stats_.orders;
            if (!rec.anonymous && !mark_seen(rec, o.id)) {
                // Refused here, before the engine: a resend must never become a second order.
                ExecReport r;
                r.type = ExecType::Reject;
                r.order_id = o.id;
                r.reason = ExecReason::DuplicateId;
                r.ts_ns = last_tick_.ts_ns;
                r.order_qty = o.qty;
                r.limit_px = o.limit_px;
                ++stats_.duplicate_orders;
                ++stats_.rejects;
                flush(rec);  // the original's ACK/FILL (still queued) must reach the client first
                send(c, r);
                break;
            }
            if (engine_) {
                engine_->add_order(rec.book_session, o);
            } else {
                rec.sim->send_order(o);
            }
            break;
        }
        case OeType::CancelRequest: {
            const OrderId id = decode_cancel_request(m);
            ++stats_.cancel_requests;
            if (engine_) {
                engine_->cancel_order(rec.book_session, id);
            } else {
                rec.sim->cancel_order(id);
            }
            break;
        }
        case OeType::ReplaceRequest: {
            const ReplaceRequest r = decode_replace_request(m);
            ++stats_.replace_requests;
            if (engine_) {
                engine_->replace_order(rec.book_session, r.id, r.new_qty, r.new_px);
            } else {
                rec.sim->replace_order(r.id, r.new_qty, r.new_px);
            }
            break;
        }
        case OeType::StatusRequest: {
            const OrderId id = decode_status_request(m);
            ++stats_.status_requests;
            flush(rec);  // anything already generated goes first, so the status is not older than it
            send(c, engine_ ? engine_->order_status(rec.book_session, id) : rec.sim->order_status(id));
            break;
        }
        default:
            throw std::runtime_error("client sent an exchange-to-client message type");
    }
}

void OrderServer::on_logon(Conn& c, const Logon& l) {
    ++stats_.logons;
    c.logged_on = true;
    c.heartbeat_ms = l.heartbeat_ms;
    SessionRec* rec = nullptr;
    if (l.session_key != 0) {
        for (auto& r : recs_) {
            if (!r->anonymous && r->key == l.session_key) rec = r.get();
        }
    }
    LogonAck ack;
    ack.instance_id = instance_id_;
    ack.heartbeat_ms = l.heartbeat_ms;
    if (rec == nullptr) {
        if (l.last_exec_id > 0) {  // it wants to resume something this exchange never had
            ++stats_.unknown_session_logons;
            ack.status = LogonStatus::UnknownSession;
            send_msg(c, encode_logon_ack(ack));
            return;
        }
        rec = &new_session(l.session_key, false);
        rec->conn = &c;
        c.rec = rec;
        ack.status = LogonStatus::New;
        send_msg(c, encode_logon_ack(ack));
        return;
    }
    if (rec->conn != nullptr && rec->conn != &c) {
        // Take-over: the old connection may still hold orders the client sent before it gave
        // up on it. Process them first, then drop it without cancel-on-disconnect.
        Conn& old = *rec->conn;
        handle_readable(old);
        old.rec = nullptr;
        old.dead = true;
        old.link.close();
        rec->conn = nullptr;
    }
    flush(*rec);  // reports generated while detached go into the log first
    rec->conn = &c;
    c.rec = rec;
    std::uint32_t replayed = 0;
    for (const ExecReport& r : rec->log) {
        if (r.exec_id > l.last_exec_id) {
            send(c, r);
            ++replayed;
        }
    }
    stats_.replayed_reports += replayed;
    ++stats_.resumes;
    ack.status = LogonStatus::Resumed;
    ack.replayed = replayed;
    send_msg(c, encode_logon_ack(ack));
}

OrderServer::SessionRec& OrderServer::new_session(std::uint64_t key, bool anonymous) {
    auto r = std::make_unique<SessionRec>();
    r->key = key;
    r->anonymous = anonymous;
    if (engine_) {
        r->book_session = engine_->open_session();
    } else {
        r->sim = std::make_unique<ExchangeSim>(/*keep_history=*/!anonymous);
        if (has_tick_) r->sim->on_tick(last_tick_);  // the new session starts at the current market
    }
    recs_.push_back(std::move(r));
    return *recs_.back();
}

bool OrderServer::mark_seen(SessionRec& r, OrderId id) {
    if (id < kMaxDenseId) {
        if (id >= r.seen.size()) r.seen.resize(std::max<std::size_t>(static_cast<std::size_t>(id) + 1, 2 * r.seen.size()), 0);
        if (r.seen[static_cast<std::size_t>(id)]) return false;
        r.seen[static_cast<std::size_t>(id)] = 1;
        return true;
    }
    return r.seen_big.insert(id).second;
}

// ---------------------------------------------------------------- output

template <typename Msg>
void OrderServer::send_msg(Conn& c, const Msg& m) {
    if (c.dead) return;
    if (c.link.queued() + sizeof m > config_.max_queued) ++stats_.slow_consumers;
    if (!c.link.write_msg(m)) c.dead = true;
    c.last_tx_ns = mono_ns();
}

void OrderServer::send(Conn& c, const ExecReport& r) {
    if (c.dead) return;
    out_.clear();
    append_report(r, out_);
    if (c.link.queued() + out_.size() > config_.max_queued) ++stats_.slow_consumers;
    if (!c.link.write(out_.data(), out_.size())) c.dead = true;
    c.last_tx_ns = mono_ns();
}

// Collects the session's new reports: logged for replay, then sent in one write if attached.
void OrderServer::flush(SessionRec& r) {
    reports_.clear();
    if (engine_) {
        engine_->poll_reports(r.book_session, reports_);
    } else {
        r.sim->poll_reports(reports_);
    }
    if (reports_.empty()) return;
    for (const ExecReport& x : reports_) {
        if (x.type == ExecType::Fill) ++stats_.fills;
        if (x.type == ExecType::Reject) ++stats_.rejects;
        if (x.type == ExecType::Cancelled) ++stats_.cancels;
        if (x.type == ExecType::Replaced) ++stats_.replaces;
        if (x.type == ExecType::CancelReject) ++stats_.cancel_rejects;
    }
    if (!r.anonymous) r.log.insert(r.log.end(), reports_.begin(), reports_.end());
    Conn* c = r.conn;
    if (c == nullptr || c->dead) return;
    out_.clear();
    for (const ExecReport& x : reports_) append_report(x, out_);
    if (c->link.queued() + out_.size() > config_.max_queued) ++stats_.slow_consumers;
    if (!c->link.write(out_.data(), out_.size())) c->dead = true;
    c->last_tx_ns = mono_ns();
}

void OrderServer::flush_all() {
    for (auto& r : recs_) {
        if (!engine_ || engine_->has_reports(r->book_session)) flush(*r);
    }
}

// ---------------------------------------------------------------- health and teardown

void OrderServer::timers() {
    const std::int64_t now = mono_ns();
    for (auto& cp : conns_) {
        Conn& c = *cp;
        if (c.dead || !c.logged_on || c.heartbeat_ms == 0) continue;
        const std::int64_t hb = static_cast<std::int64_t>(c.heartbeat_ms) * kNsPerMs;
        if (now - c.last_rx_ns > 3 * hb) {  // silent for three intervals: assume it is gone
            ++stats_.dead_peers;
            c.dead = true;
            continue;
        }
        if (now - c.last_tx_ns >= hb) {
            send_msg(c, encode_heartbeat(now));
            ++stats_.heartbeats_sent;
        }
    }
}

void OrderServer::detach(Conn& c) {
    SessionRec* r = c.rec;
    if (r == nullptr) return;
    r->conn = nullptr;
    c.rec = nullptr;
    if (r->anonymous) {  // as before Phase 3: resting orders cancelled, nobody to tell
        if (engine_) engine_->close_session(r->book_session);
        recs_.erase(std::remove_if(recs_.begin(), recs_.end(), [r](const auto& p) { return p.get() == r; }), recs_.end());
        return;
    }
    if (config_.cancel_on_disconnect) {
        const std::size_t n = engine_ ? engine_->cancel_all(r->book_session, ExecReason::SessionClosed)
                                      : r->sim->cancel_all(ExecReason::SessionClosed);
        stats_.cod_cancels += n;
        flush(*r);  // into the log, for the replay when it comes back
    }
}

std::size_t OrderServer::drop_connections() {
    std::size_t n = 0;
    for (auto& c : conns_) {
        if (c->dead) continue;
        c->link.close();
        c->dead = true;
        ++n;
    }
    remove_closed();
    return n;
}

void OrderServer::remove_closed() {
    for (auto& c : conns_) {
        if (c->dead || c->link.closed()) {
            c->dead = true;
            detach(*c);
        }
    }
    const auto before = conns_.size();
    conns_.erase(std::remove_if(conns_.begin(), conns_.end(), [](const auto& c) { return c->dead; }), conns_.end());
    stats_.sessions_closed += before - conns_.size();
}

}  // namespace oms
