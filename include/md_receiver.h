#pragma once

// Trading side of the market-data feed: listens on one UDP port per line,
// decodes packets, arbitrates A/B and hands ticks on in sequence order.
// This is the network half of Box 1; FeedHandler is the normalizing half.
//
// run() is mini_oms's event loop. Other sockets can join it through a
// PollHook: order sessions do, so execution reports are handled the moment
// they arrive instead of waiting for the next market tick.

#include "feed_arbiter.h"
#include "md_protocol.h"
#include "md_recovery.h"
#include "types.h"
#include "udp.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace oms {

// rx_ns: mono_ns() when the receiver woke up to read the batch of packets
// this tick was delivered in. Ticks held back by A/B arbitration get the time
// of the wake-up that released them.
using TickCallback = std::function<void(const Tick& t, std::int64_t rx_ns)>;

struct PollHook {
    std::function<void(std::vector<int>& fds)> add_fds;   // append fds to watch; called before every wait
    std::function<void()>                      on_ready;  // called when any of them is readable
};

// One market-data line: unicast on 127.0.0.1:port, or a multicast group (Phase 3).
struct MdLineSpec {
    std::uint16_t port  = 0;
    std::string   group;               // empty = unicast
    std::string   iface = "127.0.0.1";
};

using StaleCallback = std::function<void(bool stale)>;

// The sequencing half of the receiver (Phase 5 split it out so another thread can run it):
// A/B arbitration, optional TCP recovery, end-of-session handling and the stale flag. It sees
// decoded packets, never sockets. In single-threaded mode MdReceiver runs it itself; in
// multithreaded mode the feed thread runs it on packets handed over by the receive thread.
class MdSequencer {
public:
    explicit MdSequencer(std::int64_t gap_timeout_ns);
    void enable_recovery(const std::string& host, std::uint16_t port, const FeedRecoveryConfig& config = {});
    void set_stale_callback(StaleCallback cb) { on_stale_ = std::move(cb); }

    // One decoded packet (tick or control message), read at now_ns. In-order ticks go to ready.
    void on_packet(const MdPacket& p, std::int64_t now_ns, std::vector<Tick>& ready);
    // The recovery connection, to watch in poll(): fd -1 if there is none.
    int client_fd() const;
    short client_events() const;
    void on_client_ready(short revents, std::int64_t now_ns, std::vector<Tick>& ready);
    // Timers (A/B wait, recovery, end-of-session grace) and the stale flag. After every batch.
    void on_timer(std::int64_t now_ns, std::vector<Tick>& ready);
    // The session is over: end-of-session seen and every tick up to it delivered (or the grace
    // period after it ran out).
    bool done(std::int64_t now_ns) const;
    // Timers are running: the caller should wake up every millisecond.
    bool wants_fast_timer() const;
    void finish(std::vector<Tick>& ready);  // gives up on what is still missing
    bool stale() const { return stale_; }

    const FeedArbiter& arbiter() const { return arbiter_; }
    const FeedRecovery* recovery() const { return recovery_.get(); }
    const MdRecoveryClient* recovery_client() const { return client_.get(); }
    bool got_end_of_session() const { return got_end_; }

private:
    FeedArbiter                       arbiter_;
    bool                              got_end_ = false;
    SeqNum                            end_seq_ = 0;
    std::int64_t                      end_deadline_ns_ = 0;
    std::unique_ptr<MdRecoveryClient> client_;
    std::unique_ptr<FeedRecovery>     recovery_;
    std::int64_t                      end_grace_ns_;
    StaleCallback                     on_stale_;
    bool                              stale_ = false;
};

class MdReceiver {
public:
    // One socket per port, bound on 127.0.0.1. Port 0 picks a free port.
    explicit MdReceiver(const std::vector<std::uint16_t>& ports, std::int64_t gap_timeout_ns = 10'000'000);
    MdReceiver(const std::vector<MdLineSpec>& lines, std::int64_t gap_timeout_ns);

    // Phase 3: recover holes over TCP from the exchange's recovery server instead of skipping
    // them (md_recovery.h). Without this the receiver behaves exactly as before.
    void enable_recovery(const std::string& host, std::uint16_t port, const FeedRecoveryConfig& config = {}) {
        seq_.enable_recovery(host, port, config);
    }
    // Called when the feed becomes stale (true) or trusted again (false), before the ticks of
    // that moment are delivered.
    void set_stale_callback(StaleCallback cb) { seq_.set_stale_callback(std::move(cb)); }
    // Upgrade Phase 9 (--rx-wait spin): once data flows, poll() with a zero timeout in a loop
    // instead of sleeping in it. Still one system call per pass: kernel sockets cannot be read
    // without one (that is what kernel bypass removes).
    void set_busy_poll(bool on) { busy_poll_ = on; }
    const FeedRecovery* recovery() const { return seq_.recovery(); }
    const MdRecoveryClient* recovery_client() const { return seq_.recovery_client(); }

    // Receives until the session ends, calling on_tick for each tick in order.
    // The session ends on an EndOfSession message, or after idle_timeout_ms
    // with no packets once data has started (in case every EndOfSession was
    // lost). Returns false if no packet at all arrived within
    // first_packet_timeout_ms (0 = wait forever).
    bool run(const TickCallback& on_tick, int first_packet_timeout_ms = 0, int idle_timeout_ms = 2'000,
             const PollHook* hook = nullptr);

    std::vector<std::uint16_t> ports() const;  // the ports actually bound
    const FeedArbiter& arbiter() const { return seq_.arbiter(); }
    std::uint64_t packets(std::size_t line) const { return packets_[line]; }
    std::uint64_t bad_packets() const { return bad_packets_; }
    bool got_end_of_session() const { return seq_.got_end_of_session(); }

    // Phase 5: reads every packet waiting on line `line` without sequencing them: on_packet(p)
    // for each valid one (bad ones are counted). The receive thread uses this and hands the
    // packets to an MdSequencer on the feed thread.
    template <typename OnPacket>
    void read_line(std::size_t line, OnPacket&& on_packet) {
        alignas(8) unsigned char buf[2'048];
        long len;
        while ((len = sockets_[line].try_recv(buf, sizeof buf)) >= 0) {
            const auto p = decode_md(buf, static_cast<std::size_t>(len));
            if (!p) {
                ++bad_packets_;
                continue;
            }
            ++packets_[line];
            on_packet(*p);
        }
    }
    std::size_t lines() const { return sockets_.size(); }
    int fd(std::size_t line) const { return sockets_[line].fd(); }

private:
    void drain(std::size_t line, std::int64_t now_ns, std::vector<Tick>& ready);

    std::vector<UdpSocket>     sockets_;
    std::vector<std::uint64_t> packets_;  // valid packets per line, including control messages
    std::uint64_t              bad_packets_ = 0;
    MdSequencer                seq_;
    bool                       busy_poll_ = false;
};

}  // namespace oms
