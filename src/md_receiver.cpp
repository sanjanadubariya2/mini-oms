#include "md_receiver.h"

#include "clock.h"
#include "md_protocol.h"

#include <poll.h>

#include <algorithm>
#include <cerrno>
#include <system_error>

namespace oms {
namespace {

constexpr std::int64_t kNsPerMs = 1'000'000;
constexpr std::int64_t kEndGraceNs = 200 * kNsPerMs;  // after EndOfSession, wait this long for stragglers

}  // namespace

// ---- MdSequencer -------------------------------------------------------------------------

MdSequencer::MdSequencer(std::int64_t gap_timeout_ns) : arbiter_(gap_timeout_ns), end_grace_ns_(kEndGraceNs) {}

void MdSequencer::enable_recovery(const std::string& host, std::uint16_t port, const FeedRecoveryConfig& config) {
    client_ = std::make_unique<MdRecoveryClient>(host, port);
    recovery_ = std::make_unique<FeedRecovery>(arbiter_, *client_, config);  // switches the arbiter to Hold
    // At the end, leave time for a tail retransmission and a snapshot.
    end_grace_ns_ = kEndGraceNs + config.ab_wait_ns + 2 * config.request_timeout_ns;
}

void MdSequencer::on_packet(const MdPacket& p, std::int64_t now_ns, std::vector<Tick>& ready) {
    if (p.type == MdType::EndOfSession) {
        got_end_ = true;
        const SeqNum seq = p.tick.seq;  // a copy: std::max takes references, and the field is packed
        end_seq_ = std::max(end_seq_, seq);
    } else {
        arbiter_.on_packet(p.tick, now_ns, ready);
    }
}

int MdSequencer::client_fd() const { return client_ ? client_->fd() : -1; }
short MdSequencer::client_events() const { return client_ ? client_->poll_events() : 0; }

void MdSequencer::on_client_ready(short revents, std::int64_t now_ns, std::vector<Tick>& ready) {
    if (client_ && revents != 0) client_->on_ready(revents, *recovery_, now_ns, ready);
}

void MdSequencer::on_timer(std::int64_t now_ns, std::vector<Tick>& ready) {
    if (got_end_ && end_deadline_ns_ == 0) end_deadline_ns_ = now_ns + end_grace_ns_;
    arbiter_.on_timer(now_ns, ready);  // a no-op under recovery (Hold policy)
    if (recovery_) {
        if (got_end_) recovery_->set_last_seq(end_seq_, now_ns);
        recovery_->on_timer(now_ns, ready);
        const bool s = recovery_->stale();
        if (s != stale_) {
            stale_ = s;
            if (on_stale_) on_stale_(s);  // before the ticks of this moment are delivered
        }
    }
}

bool MdSequencer::done(std::int64_t now_ns) const {
    // (with recovery, next_expected() passes end_seq_ once the tail is recovered)
    return got_end_ && (arbiter_.next_expected() > end_seq_ || now_ns >= end_deadline_ns_);
}

bool MdSequencer::wants_fast_timer() const {
    return arbiter_.waiting() || got_end_ || (recovery_ && recovery_->busy());
}

void MdSequencer::finish(std::vector<Tick>& ready) { arbiter_.finish(got_end_ ? end_seq_ : 0, ready); }

// ---- MdReceiver --------------------------------------------------------------------------

MdReceiver::MdReceiver(const std::vector<std::uint16_t>& ports, std::int64_t gap_timeout_ns) : seq_(gap_timeout_ns) {
    for (std::uint16_t p : ports) sockets_.push_back(UdpSocket::receiver(p));
    packets_.assign(sockets_.size(), 0);
}

MdReceiver::MdReceiver(const std::vector<MdLineSpec>& lines, std::int64_t gap_timeout_ns) : seq_(gap_timeout_ns) {
    for (const MdLineSpec& l : lines) {
        sockets_.push_back(l.group.empty() ? UdpSocket::receiver(l.port)
                                           : UdpSocket::multicast_receiver(l.group, l.port, l.iface));
    }
    packets_.assign(sockets_.size(), 0);
}

std::vector<std::uint16_t> MdReceiver::ports() const {
    std::vector<std::uint16_t> out;
    for (const UdpSocket& s : sockets_) out.push_back(s.local_port());
    return out;
}

bool MdReceiver::run(const TickCallback& on_tick, int first_packet_timeout_ms, int idle_timeout_ms,
                     const PollHook* hook) {
    std::vector<pollfd> fds;
    std::vector<int> extra;  // the hook's fds, gathered again before every wait
    std::vector<Tick> ready;
    ready.reserve(1'024);
    const auto emit = [&](std::int64_t rx_ns) {
        for (const Tick& t : ready) on_tick(t, rx_ns);
        ready.clear();
    };

    bool started = false;
    std::int64_t last_rx_ns = 0;
    while (true) {
        const std::int64_t now = mono_ns();
        if (seq_.done(now)) break;
        if (started && !seq_.got_end_of_session() && now - last_rx_ns >= idle_timeout_ms * kNsPerMs) break;

        fds.clear();
        for (const UdpSocket& s : sockets_) fds.push_back(pollfd{s.fd(), POLLIN, 0});
        extra.clear();
        if (hook && hook->add_fds) hook->add_fds(extra);
        for (int fd : extra) fds.push_back(pollfd{fd, POLLIN, 0});
        const std::size_t client_at = fds.size();
        const bool client_watch = seq_.client_fd() >= 0;
        if (client_watch) fds.push_back(pollfd{seq_.client_fd(), seq_.client_events(), 0});

        // Before data: block. During a hole or the end grace: wake every 1 ms
        // to run the timers. Otherwise: wake every 100 ms for the idle check.
        int timeout_ms = 100;
        if (!started) timeout_ms = first_packet_timeout_ms > 0 ? first_packet_timeout_ms : -1;
        else if (busy_poll_) timeout_ms = 0;
        else if (seq_.wants_fast_timer()) timeout_ms = 1;

        const int n = ::poll(fds.data(), fds.size(), timeout_ms);
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::system_error(errno, std::generic_category(), "poll");
        }
        if (n == 0 && !started) return false;

        const std::int64_t t = mono_ns();
        for (std::size_t i = 0; i < sockets_.size(); ++i) {
            if (fds[i].revents & POLLIN) {
                drain(i, t, ready);
                started = true;
                last_rx_ns = t;
            }
        }
        bool hook_ready = false;
        for (std::size_t i = sockets_.size(); i < client_at; ++i) {
            if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) hook_ready = true;
        }
        // Execution reports first: the OMS should know about fills before the
        // strategy decides on the next tick.
        if (hook_ready && hook->on_ready) hook->on_ready();
        if (client_watch) seq_.on_client_ready(fds[client_at].revents, t, ready);
        seq_.on_timer(t, ready);
        emit(t);
    }
    seq_.finish(ready);
    emit(mono_ns());
    return true;
}

void MdReceiver::drain(std::size_t line, std::int64_t now, std::vector<Tick>& ready) {
    read_line(line, [&](const MdPacket& p) { seq_.on_packet(p, now, ready); });
}

}  // namespace oms
