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

MdReceiver::MdReceiver(const std::vector<std::uint16_t>& ports, std::int64_t gap_timeout_ns)
    : arbiter_(gap_timeout_ns) {
    for (std::uint16_t p : ports) sockets_.push_back(UdpSocket::receiver(p));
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
    std::int64_t end_deadline_ns = 0;

    while (true) {
        const std::int64_t now = mono_ns();
        if (got_end_ && (arbiter_.next_expected() > end_seq_ || now >= end_deadline_ns)) break;
        if (started && !got_end_ && now - last_rx_ns >= idle_timeout_ms * kNsPerMs) break;

        fds.clear();
        for (const UdpSocket& s : sockets_) fds.push_back(pollfd{s.fd(), POLLIN, 0});
        extra.clear();
        if (hook && hook->add_fds) hook->add_fds(extra);
        for (int fd : extra) fds.push_back(pollfd{fd, POLLIN, 0});

        // Before data: block. During a hole or the end grace: wake every 1 ms
        // to run the timers. Otherwise: wake every 100 ms for the idle check.
        int timeout_ms = 100;
        if (!started) timeout_ms = first_packet_timeout_ms > 0 ? first_packet_timeout_ms : -1;
        else if (arbiter_.waiting() || got_end_) timeout_ms = 1;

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
        for (std::size_t i = sockets_.size(); i < fds.size(); ++i) {
            if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) hook_ready = true;
        }

        // Execution reports first: the OMS should know about fills before the
        // strategy decides on the next tick.
        if (hook_ready && hook->on_ready) hook->on_ready();

        if (got_end_ && end_deadline_ns == 0) end_deadline_ns = t + kEndGraceNs;
        arbiter_.on_timer(t, ready);
        emit(t);
    }

    arbiter_.finish(got_end_ ? end_seq_ : 0, ready);
    emit(mono_ns());
    return true;
}

void MdReceiver::drain(std::size_t line, std::int64_t now, std::vector<Tick>& ready) {
    alignas(8) unsigned char buf[2'048];
    long len;
    while ((len = sockets_[line].try_recv(buf, sizeof buf)) >= 0) {
        const auto p = decode_md(buf, static_cast<std::size_t>(len));
        if (!p) {
            ++bad_packets_;
            continue;
        }
        ++packets_[line];
        if (p->type == MdType::EndOfSession) {
            got_end_ = true;
            end_seq_ = std::max(end_seq_, p->tick.seq);
        } else {
            arbiter_.on_packet(p->tick, now, ready);
        }
    }
}

}  // namespace oms
