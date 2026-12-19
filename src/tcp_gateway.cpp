#include "tcp_gateway.h"

#include "clock.h"

#include <poll.h>

#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <system_error>
#include <thread>

namespace oms {

namespace {
constexpr std::int64_t kNsPerMs = 1'000'000;
}  // namespace

int TcpOrderGateway::backoff_ms(const SessionConfig& c, int attempt) {
    std::int64_t d = c.backoff_initial_ms;
    for (int i = 0; i < attempt && d < c.backoff_max_ms; ++i) d *= 2;
    return static_cast<int>(std::min<std::int64_t>(d, c.backoff_max_ms));
}

TcpOrderGateway::TcpOrderGateway(const std::string& host, std::uint16_t port)
    : host_(host), port_(port), session_mode_(false) {
    conn_ = std::make_unique<BufferedConn>(TcpSocket::connect(host, port));
    state_ = State::Up;
}

TcpOrderGateway::TcpOrderGateway(const std::string& host, std::uint16_t port, const SessionConfig& config)
    : host_(host), port_(port), session_mode_(true), cfg_(config) {
    if (cfg_.session_key == 0) throw std::invalid_argument("session_key must be non-zero");
    last_exec_id_ = cfg_.resume_exec_id;
    had_session_ = cfg_.resume_exec_id > 0;  // resuming a journal: the exchange must know us
    const std::int64_t now = mono_ns();
    if (!connect_and_logon(now)) throw std::system_error(ECONNREFUSED, std::generic_category(), "connect " + host);
    if (!cfg_.block_on_logon) return;
    while (state_ == State::LoggingOn) {
        const std::int64_t left_ms = (logon_deadline_ns_ - mono_ns()) / kNsPerMs;
        if (left_ms <= 0) throw std::runtime_error("logon timed out");
        pollfd p{conn_->fd(), POLLIN, 0};
        ::poll(&p, 1, static_cast<int>(left_ms));
        read_available(&early_);  // a replay can arrive before the ack: keep it for the first poll
        if (state_ == State::Down || state_ == State::Failed) throw std::runtime_error("connection lost during logon");
    }
}

bool TcpOrderGateway::connect_and_logon(std::int64_t now) {
    try {
        conn_ = std::make_unique<BufferedConn>(TcpSocket::connect(host_, port_), 4u << 20, cfg_.io ? cfg_.io : &real_io());
    } catch (const std::system_error&) {
        conn_.reset();
        return false;
    }
    decoder_ = StreamDecoder();
    rx_.clear();
    status_pending_ = 0;
    last_rx_ns_ = last_tx_ns_ = now;
    state_ = State::LoggingOn;
    logon_deadline_ns_ = now + static_cast<std::int64_t>(cfg_.logon_timeout_ms) * kNsPerMs;
    return send_msg(encode_logon(Logon{cfg_.session_key, last_exec_id_, cfg_.heartbeat_ms}));
}

template <typename Msg>
bool TcpOrderGateway::send_msg(const Msg& m) {
    if (!conn_ || !conn_->write_msg(m)) return false;
    if (cfg_.heartbeat_ms > 0 && session_mode_) last_tx_ns_ = mono_ns();
    return true;
}

void TcpOrderGateway::lost(std::int64_t now, bool dead_peer) {
    ++stats_.disconnects;
    if (dead_peer) ++stats_.dead_peer;
    conn_.reset();  // closes the socket: the exchange sees the disconnect
    status_pending_ = 0;
    if (!session_mode_) {
        state_ = State::Failed;
        return;
    }
    state_ = State::Down;
    attempt_ = 0;
    next_attempt_ns_ = now + static_cast<std::int64_t>(backoff_ms(cfg_, 0)) * kNsPerMs;
}

void TcpOrderGateway::drop_connection() {
    if (conn_) lost(mono_ns(), false);
}

// ---------------------------------------------------------------- requests

void TcpOrderGateway::send_order(const Order& order) {
    if (state_ != State::Up) {
        ++stats_.sent_while_down;  // not queued and not resent: reconciliation will settle it
        if (!session_mode_) throw std::runtime_error("exchange closed the order connection");
        return;
    }
    if (!send_msg(encode_new_order(order))) lost(mono_ns(), false);
}

void TcpOrderGateway::cancel_order(OrderId id) {
    if (state_ != State::Up) {
        ++stats_.sent_while_down;
        if (!session_mode_) throw std::runtime_error("exchange closed the order connection");
        return;
    }
    if (!send_msg(encode_cancel_request(id))) lost(mono_ns(), false);
}

void TcpOrderGateway::replace_order(OrderId id, Qty new_qty, Price new_px) {
    if (state_ != State::Up) {
        ++stats_.sent_while_down;
        if (!session_mode_) throw std::runtime_error("exchange closed the order connection");
        return;
    }
    if (!send_msg(encode_replace_request(ReplaceRequest{id, new_qty, new_px}))) lost(mono_ns(), false);
}

void TcpOrderGateway::request_status(OrderId id) {
    if (state_ != State::Up) return;
    if (!send_msg(encode_status_request(id))) return lost(mono_ns(), false);
    ++status_pending_;
    ++stats_.status_requests;
}

// ---------------------------------------------------------------- input

void TcpOrderGateway::poll_reports(std::vector<ExecReport>& out) {
    if (!early_.empty()) {
        out.insert(out.end(), early_.begin(), early_.end());
        early_.clear();
    }
    service();
    read_available(&out);
}

void TcpOrderGateway::read_available(std::vector<ExecReport>* out) {
    if (!conn_ || (state_ != State::Up && state_ != State::LoggingOn)) return;
    rx_.clear();
    if (conn_->read(rx_) > 0) {
        if (session_mode_ && cfg_.heartbeat_ms > 0) last_rx_ns_ = mono_ns();
        decoder_.feed(rx_.data(), rx_.size());
    }
    try {
        while (const auto m = decoder_.next()) {
            switch (m->type) {
                case OeType::ExecReport:
                case OeType::CancelReject: {
                    const ExecReport r = decode_exec_report(*m);
                    if (r.type == ExecType::Status) {
                        if (status_pending_ > 0) --status_pending_;
                    } else if (r.exec_id > last_exec_id_) {
                        last_exec_id_ = r.exec_id;
                    }
                    out->push_back(r);
                    break;
                }
                case OeType::LogonAck: {
                    if (state_ != State::LoggingOn) throw std::runtime_error("unexpected LogonAck");
                    const LogonAck a = decode_logon_ack(*m);
                    last_ack_ = a;
                    stats_.replayed += a.replayed;
                    ++stats_.logons;
                    if (had_session_) ++stats_.reconnects;
                    // Resumed only if the exchange says so and it is the same exchange instance;
                    // a brand-new session is fine only if we never had one.
                    bool resumed = a.status == LogonStatus::Resumed || (a.status == LogonStatus::New && !had_session_);
                    if (instance_id_ != 0 && a.instance_id != instance_id_) resumed = false;
                    resumed_ = resumed;
                    instance_id_ = a.instance_id;
                    had_session_ = true;
                    ++epoch_;
                    attempt_ = 0;
                    state_ = State::Up;
                    break;
                }
                case OeType::Heartbeat:
                    break;
                default:
                    throw std::runtime_error("exchange sent an unexpected message type");
            }
        }
    } catch (const std::exception&) {
        lost(mono_ns(), false);  // the stream can't be trusted any more
        return;
    }
    if (conn_ && conn_->closed()) lost(mono_ns(), false);
}

bool TcpOrderGateway::wait_for_reports(int timeout_ms) {
    if (state_ == State::Failed) return false;
    if (conn_ && (state_ == State::Up || state_ == State::LoggingOn)) {
        pollfd p{conn_->fd(), conn_->poll_events(), 0};
        ::poll(&p, 1, timeout_ms);
        if (p.revents & POLLOUT) conn_->flush();
        return true;
    }
    // Down: nothing can arrive until the next reconnect attempt.
    const std::int64_t wait_ms = std::max<std::int64_t>(0, (next_attempt_ns_ - mono_ns()) / kNsPerMs);
    std::this_thread::sleep_for(std::chrono::milliseconds(std::min<std::int64_t>(wait_ms, timeout_ms)));
    service();
    return state_ != State::Failed;
}

// ---------------------------------------------------------------- timers

void TcpOrderGateway::service() {
    if (conn_ && conn_->wants_write() && !conn_->flush()) lost(mono_ns(), false);
    if (!session_mode_) {
        if (conn_ && conn_->closed()) lost(mono_ns(), false);
        return;
    }
    const std::int64_t now = mono_ns();
    const std::int64_t hb = static_cast<std::int64_t>(cfg_.heartbeat_ms) * kNsPerMs;
    const auto fail_attempt = [&] {
        ++stats_.failed_attempts;
        conn_.reset();
        ++attempt_;
        if (attempt_ >= cfg_.max_attempts) {
            state_ = State::Failed;
            return;
        }
        state_ = State::Down;
        next_attempt_ns_ = now + static_cast<std::int64_t>(backoff_ms(cfg_, attempt_)) * kNsPerMs;
    };
    switch (state_) {
        case State::Up:
            if (hb > 0) {
                if (now - last_rx_ns_ > 3 * hb) return lost(now, true);  // silent too long: assume dead
                if (now - last_tx_ns_ >= hb) {
                    if (!send_msg(encode_heartbeat(now))) return lost(now, false);
                    ++stats_.heartbeats_sent;
                }
            }
            break;
        case State::LoggingOn:
            if (now > logon_deadline_ns_) fail_attempt();
            break;
        case State::Down:
            if (now >= next_attempt_ns_ && !connect_and_logon(now)) fail_attempt();
            break;
        case State::Failed:
            break;
    }
}

LinkInfo TcpOrderGateway::link() const {
    LinkInfo l;
    l.state = state_ == State::Up ? LinkState::Up : state_ == State::Failed ? LinkState::Failed : LinkState::Down;
    l.epoch = epoch_;
    l.resumed = resumed_;
    return l;
}

}  // namespace oms
