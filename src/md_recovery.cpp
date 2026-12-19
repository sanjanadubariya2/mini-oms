#include "md_recovery.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <system_error>

namespace oms {

namespace {

template <typename Msg>
OeHeader header(MdRecType t) {
    return OeHeader{static_cast<std::uint16_t>(sizeof(Msg)), static_cast<OeType>(t), kMdRecVersion};
}

template <typename Msg>
Msg view_as(const MsgView& m) {
    if (m.len != sizeof(Msg)) throw std::runtime_error("md recovery: bad message length");
    Msg x;
    std::memcpy(&x, m.data, sizeof x);
    return x;
}

RecoveryStatus checked(RecoveryStatus s) {
    const auto v = static_cast<std::uint8_t>(s);
    if (v < 1 || v > 5) throw std::runtime_error("md recovery: bad status");
    return s;
}

template <typename Msg>
void append(std::vector<unsigned char>& out, const Msg& m) {
    const auto* p = reinterpret_cast<const unsigned char*>(&m);
    out.insert(out.end(), p, p + sizeof m);
}

MdRecType type_of(const MsgView& m) { return static_cast<MdRecType>(static_cast<std::uint8_t>(m.type)); }

}  // namespace

const char* to_string(RecoveryStatus s) {
    switch (s) {
        case RecoveryStatus::Ok: return "ok";
        case RecoveryStatus::OutOfWindow: return "out_of_window";
        case RecoveryStatus::TooLarge: return "too_large";
        case RecoveryStatus::Empty: return "empty";
        case RecoveryStatus::Unavailable: return "unavailable";
    }
    return "?";
}

const char* to_string(FeedState s) {
    switch (s) {
        case FeedState::Live: return "live";
        case FeedState::Retransmitting: return "retransmitting";
        case FeedState::Snapshotting: return "snapshotting";
        case FeedState::Stale: return "stale";
    }
    return "?";
}

// ================================================================ FeedRecovery

FeedRecovery::FeedRecovery(FeedArbiter& arbiter, RecoveryChannel& channel, const FeedRecoveryConfig& config)
    : arbiter_(arbiter), channel_(channel), cfg_(config) {
    arbiter_.set_policy(HolePolicy::Hold);  // holes wait for us, not for a timer
}

void FeedRecovery::set_last_seq(SeqNum last_seq, std::int64_t now_ns) {
    if (last_seq > last_seq_) {
        last_seq_ = last_seq;
        last_seq_at_ns_ = now_ns;
    }
}

void FeedRecovery::on_timer(std::int64_t now, std::vector<Tick>& out) {
    switch (state_) {
        case FeedState::Live: {
            const SeqRange h = arbiter_.hole(last_seq_);
            if (h.count == 0) return;
            // Give the other line its chance first: most single-line losses are filled by A/B.
            const bool held = arbiter_.pending() > 0;
            const std::int64_t waited = held ? arbiter_.oldest_wait_ns(now) : now - last_seq_at_ns_;
            if (waited < cfg_.ab_wait_ns) return;
            episode_start_ns_ = now - waited;
            if (h.count > cfg_.max_retransmit) {
                start_snapshot(now);  // too big to replay: resynchronise instead
            } else {
                start_retransmit(h, now);
            }
            return;
        }
        case FeedState::Retransmitting:
            if (arbiter_.overflows() != overflows_at_ask_) {
                // The buffer filled up while we waited and the arbiter gave up on the hole:
                // the retransmission can no longer be used. Resynchronise.
                ++stats_.retransmit_failed;
                start_snapshot(now);
            } else if (now >= deadline_ns_) {
                ++stats_.timeouts;
                ++stats_.retransmit_failed;
                start_snapshot(now);
            }
            return;
        case FeedState::Snapshotting:
            if (now >= deadline_ns_) {
                ++stats_.timeouts;
                ++stats_.snapshot_failed;
                enter_stale(now);
            }
            return;
        case FeedState::Stale:
            if (now < deadline_ns_) return;
            if (req_id_ != 0) {  // the retry went unanswered
                ++stats_.timeouts;
                ++stats_.snapshot_failed;
                req_id_ = 0;
                deadline_ns_ = now + cfg_.snapshot_retry_ns;
                return;
            }
            if (send_snapshot_request()) {
                deadline_ns_ = now + cfg_.request_timeout_ns;
            } else {
                ++stats_.snapshot_failed;
                req_id_ = 0;
                deadline_ns_ = now + cfg_.snapshot_retry_ns;
            }
            return;
    }
    (void)out;
}

void FeedRecovery::start_retransmit(SeqRange h, std::int64_t now) {
    const std::uint32_t req = ++next_req_;
    ++stats_.retransmit_requests;
    if (!channel_.request_retransmit(req, h.from, static_cast<std::uint32_t>(h.count))) {
        ++stats_.retransmit_failed;
        start_snapshot(now);
        return;
    }
    state_ = FeedState::Retransmitting;
    req_id_ = req;
    asked_ = h;
    overflows_at_ask_ = arbiter_.overflows();
    deadline_ns_ = now + cfg_.request_timeout_ns;
}

// Sets req_id_ and what the answer must cover: the last seq still missing. A snapshot older
// than that cannot rebuild the feed (the server is behind the data we already hold, or the
// missing seqs were never published): taking it and going Live would just find the same hole
// again and ask again, in a loop.
bool FeedRecovery::send_snapshot_request() {
    const SeqRange h = arbiter_.hole(last_seq_);
    snap_must_reach_ = h.count > 0 ? h.from + h.count - 1 : 0;
    req_id_ = ++next_req_;
    ++stats_.snapshot_requests;
    return channel_.request_snapshot(req_id_);
}

void FeedRecovery::start_snapshot(std::int64_t now) {
    if (!send_snapshot_request()) {
        ++stats_.snapshot_failed;
        enter_stale(now);
        return;
    }
    state_ = FeedState::Snapshotting;
    deadline_ns_ = now + cfg_.request_timeout_ns;
}

void FeedRecovery::enter_stale(std::int64_t now) {
    if (state_ != FeedState::Stale) ++stats_.stale_episodes;
    state_ = FeedState::Stale;
    req_id_ = 0;
    deadline_ns_ = now + cfg_.snapshot_retry_ns;
}

void FeedRecovery::back_to_live(std::int64_t now) {
    state_ = FeedState::Live;
    req_id_ = 0;
    ++stats_.recoveries;
    const std::int64_t d = now - episode_start_ns_;
    stats_.last_recovery_ns = d;
    stats_.max_recovery_ns = std::max(stats_.max_recovery_ns, d);
    stats_.total_recovery_ns += d;
}

void FeedRecovery::on_recovered(std::uint32_t /*req_id*/, const Tick& t, std::vector<Tick>& out) {
    // Any recovered tick is real data, even from an abandoned request: the arbiter drops it
    // if it is no longer needed.
    const std::uint64_t before = arbiter_.recovered();
    arbiter_.on_recovered(t, out);
    stats_.recovered_ticks += arbiter_.recovered() - before;
}

void FeedRecovery::on_retransmit_done(std::uint32_t req_id, RecoveryStatus status, std::int64_t now,
                                      std::vector<Tick>& /*out*/) {
    if (state_ != FeedState::Retransmitting || req_id != req_id_) return;  // late answer: ignore
    if (status == RecoveryStatus::Ok && arbiter_.next_expected() >= asked_.from + asked_.count) {
        ++stats_.retransmit_ok;
        back_to_live(now);
        return;
    }
    ++stats_.retransmit_failed;  // refused (out of window, too large) or incomplete
    start_snapshot(now);
}

void FeedRecovery::on_snapshot(std::uint32_t req_id, RecoveryStatus status, const Tick& t, std::int64_t now,
                               std::vector<Tick>& out) {
    if (req_id == 0 || req_id != req_id_) return;
    if (state_ != FeedState::Snapshotting && state_ != FeedState::Stale) return;
    if (status != RecoveryStatus::Ok) {
        ++stats_.snapshot_failed;
        enter_stale(now);
        return;
    }
    if (t.seq < snap_must_reach_) {
        ++stats_.snapshot_too_old;
        ++stats_.snapshot_failed;
        enter_stale(now);  // retried at snapshot_retry_ns, never in a tight loop
        return;
    }
    // Everything before the snapshot that never came is lost for good; what is held after
    // it is delivered behind it.
    arbiter_.skip_to(t.seq, out);
    on_recovered(req_id, t, out);
    ++stats_.snapshots_applied;
    back_to_live(now);
}

void FeedRecovery::on_channel_lost(std::int64_t now, std::vector<Tick>& /*out*/) {
    switch (state_) {
        case FeedState::Retransmitting:
            ++stats_.retransmit_failed;
            start_snapshot(now);  // reconnects if it can
            break;
        case FeedState::Snapshotting:
            ++stats_.snapshot_failed;
            enter_stale(now);
            break;
        case FeedState::Stale:
            req_id_ = 0;
            deadline_ns_ = now + cfg_.snapshot_retry_ns;
            break;
        case FeedState::Live:
            break;
    }
}

// ================================================================ server

MdRecoveryServer::MdRecoveryServer(std::uint16_t port, std::size_t window, std::uint32_t max_count,
                                   const std::string& bind_ip)
    : listener_(TcpSocket::listen(bind_ip, port)), window_(window), max_count_(max_count), ring_(window) {
    if (window_ == 0) throw std::invalid_argument("retransmit window must be > 0");
    out_.reserve(64 * 1'024);
}

void MdRecoveryServer::record(const Tick& t) {
    if (first_seq_ == 0) first_seq_ = t.seq;
    ring_[static_cast<std::size_t>(t.seq % window_)] = t;
    last_seq_ = t.seq;
}

SeqNum MdRecoveryServer::first_kept() const {
    if (last_seq_ == 0) return 0;
    const SeqNum by_window = last_seq_ >= window_ ? last_seq_ - window_ + 1 : 1;
    return std::max(first_seq_, by_window);
}

void MdRecoveryServer::poll(std::chrono::nanoseconds timeout) {
    fds_.clear();
    append_fds(fds_);
    const auto ns = std::max<std::int64_t>(0, timeout.count());
    const timespec ts{static_cast<time_t>(ns / 1'000'000'000), static_cast<long>(ns % 1'000'000'000)};
    if (::ppoll(fds_.data(), fds_.size(), &ts, nullptr) < 0) {
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "ppoll");
        return;
    }
    handle(fds_.data(), fds_.size());
}

void MdRecoveryServer::append_fds(std::vector<pollfd>& fds) const {
    fds.push_back(pollfd{listener_.fd(), POLLIN, 0});
    for (const auto& c : conns_) fds.push_back(pollfd{c->link.fd(), c->link.poll_events(), 0});
}

void MdRecoveryServer::handle(const pollfd* fds, std::size_t n) {
    for (std::size_t i = 1; i < n && i - 1 < conns_.size(); ++i) {
        Conn& c = *conns_[i - 1];
        if (fds[i].revents & POLLOUT) c.link.flush();
        if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) serve(c);
    }
    if (n > 0 && (fds[0].revents & POLLIN)) {
        while (auto s = listener_.accept()) {
            conns_.push_back(std::make_unique<Conn>(BufferedConn(std::move(*s), 16u << 20)));
            ++stats_.connections;
        }
    }
    conns_.erase(std::remove_if(conns_.begin(), conns_.end(), [](const auto& c) { return c->dead || c->link.closed(); }),
                 conns_.end());
}

void MdRecoveryServer::serve(Conn& c) {
    c.rx.clear();
    c.link.read(c.rx);
    c.decoder.feed(c.rx.data(), c.rx.size());
    out_.clear();
    try {
        while (const auto m = c.decoder.next()) {
            switch (type_of(*m)) {
                case MdRecType::RetransmitRequest: {
                    const auto r = view_as<RetransmitRequestMsg>(*m);
                    ++stats_.retransmit_requests;
                    RetransmitDoneMsg done{header<RetransmitDoneMsg>(MdRecType::RetransmitDone), r.req_id,
                                           RecoveryStatus::Ok, 0, first_kept(), last_seq_};
                    if (r.count == 0 || r.count > max_count_) {
                        done.status = RecoveryStatus::TooLarge;
                        ++stats_.too_large;
                    } else if (last_seq_ == 0 || r.from < first_kept() || r.from + r.count - 1 > last_seq_) {
                        done.status = RecoveryStatus::OutOfWindow;  // too old (overwritten) or not published yet
                        ++stats_.out_of_window;
                    } else {
                        for (SeqNum s = r.from; s < r.from + r.count; ++s) {
                            append(out_, RecoveredTickMsg{header<RecoveredTickMsg>(MdRecType::RecoveredTick), r.req_id,
                                                          ring_[static_cast<std::size_t>(s % window_)]});
                        }
                        done.count = r.count;
                        stats_.ticks_resent += r.count;
                    }
                    append(out_, done);
                    break;
                }
                case MdRecType::SnapshotRequest: {
                    const auto r = view_as<SnapshotRequestMsg>(*m);
                    SnapshotMsg s{header<SnapshotMsg>(MdRecType::Snapshot), r.req_id, RecoveryStatus::Ok, Tick{}};
                    if (!snapshots_enabled_) {
                        s.status = RecoveryStatus::Unavailable;
                        ++stats_.refused;
                    } else if (last_seq_ == 0) {
                        s.status = RecoveryStatus::Empty;
                    } else {
                        s.tick = ring_[static_cast<std::size_t>(last_seq_ % window_)];
                        ++stats_.snapshots;
                    }
                    append(out_, s);
                    break;
                }
                default:
                    throw std::runtime_error("md recovery: unexpected message type");
            }
        }
    } catch (const std::exception& e) {
        std::fprintf(stderr, "md recovery: protocol error (%s), disconnecting\n", e.what());
        ++stats_.protocol_errors;
        c.dead = true;
        return;
    }
    if (!out_.empty() && !c.link.write(out_.data(), out_.size())) c.dead = true;
}

// ================================================================ client

MdRecoveryClient::MdRecoveryClient(const std::string& host, std::uint16_t port) : host_(host), port_(port) {
    rx_.reserve(64 * 1'024);
}

bool MdRecoveryClient::ensure_connected() {
    if (connected()) return true;
    try {
        conn_ = std::make_unique<BufferedConn>(TcpSocket::connect(host_, port_));
    } catch (const std::system_error&) {
        conn_.reset();
        return false;
    }
    decoder_ = StreamDecoder(kMdRecVersion);
    ++connects_;
    return true;
}

template <typename Msg>
bool MdRecoveryClient::send_msg(const Msg& m) {
    if (!ensure_connected()) return false;
    return conn_->write_msg(m);
}

bool MdRecoveryClient::request_retransmit(std::uint32_t req_id, SeqNum from, std::uint32_t count) {
    return send_msg(RetransmitRequestMsg{header<RetransmitRequestMsg>(MdRecType::RetransmitRequest), req_id, from, count});
}

bool MdRecoveryClient::request_snapshot(std::uint32_t req_id) {
    return send_msg(SnapshotRequestMsg{header<SnapshotRequestMsg>(MdRecType::SnapshotRequest), req_id});
}

void MdRecoveryClient::on_ready(short revents, FeedRecovery& rec, std::int64_t now, std::vector<Tick>& out) {
    if (!conn_) return;
    if (revents & POLLOUT) conn_->flush();
    rx_.clear();
    conn_->read(rx_);
    decoder_.feed(rx_.data(), rx_.size());
    try {
        while (const auto m = decoder_.next()) {
            switch (type_of(*m)) {
                case MdRecType::RecoveredTick: {
                    const auto r = view_as<RecoveredTickMsg>(*m);
                    rec.on_recovered(r.req_id, r.tick, out);
                    break;
                }
                case MdRecType::RetransmitDone: {
                    const auto r = view_as<RetransmitDoneMsg>(*m);
                    rec.on_retransmit_done(r.req_id, checked(r.status), now, out);
                    break;
                }
                case MdRecType::Snapshot: {
                    const auto r = view_as<SnapshotMsg>(*m);
                    rec.on_snapshot(r.req_id, checked(r.status), r.tick, now, out);
                    break;
                }
                default:
                    throw std::runtime_error("md recovery: unexpected message type");
            }
        }
    } catch (const std::exception&) {
        conn_->close();
    }
    if (conn_->closed()) {
        conn_.reset();
        rec.on_channel_lost(now, out);
    }
}

}  // namespace oms
