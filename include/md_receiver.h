#pragma once

// Trading side of the market-data feed: listens on one UDP port per line,
// decodes packets, arbitrates A/B and hands ticks on in sequence order.
// This is the network half of Box 1; FeedHandler is the normalizing half.
//
// run() is mini_oms's event loop. Other sockets can join it through a
// PollHook: order sessions do, so execution reports are handled the moment
// they arrive instead of waiting for the next market tick.

#include "feed_arbiter.h"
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

class MdReceiver {
public:
    // One socket per port, bound on 127.0.0.1. Port 0 picks a free port.
    explicit MdReceiver(const std::vector<std::uint16_t>& ports, std::int64_t gap_timeout_ns = 10'000'000);
    MdReceiver(const std::vector<MdLineSpec>& lines, std::int64_t gap_timeout_ns);

    // Phase 3: recover holes over TCP from the exchange's recovery server instead of skipping
    // them (md_recovery.h). Without this the receiver behaves exactly as before.
    void enable_recovery(const std::string& host, std::uint16_t port, const FeedRecoveryConfig& config = {});
    // Called when the feed becomes stale (true) or trusted again (false), before the ticks of
    // that moment are delivered.
    void set_stale_callback(StaleCallback cb) { on_stale_ = std::move(cb); }
    const FeedRecovery* recovery() const { return recovery_.get(); }
    const MdRecoveryClient* recovery_client() const { return client_.get(); }

    // Receives until the session ends, calling on_tick for each tick in order.
    // The session ends on an EndOfSession message, or after idle_timeout_ms
    // with no packets once data has started (in case every EndOfSession was
    // lost). Returns false if no packet at all arrived within
    // first_packet_timeout_ms (0 = wait forever).
    bool run(const TickCallback& on_tick, int first_packet_timeout_ms = 0, int idle_timeout_ms = 2'000,
             const PollHook* hook = nullptr);

    std::vector<std::uint16_t> ports() const;  // the ports actually bound
    const FeedArbiter& arbiter() const { return arbiter_; }
    std::uint64_t packets(std::size_t line) const { return packets_[line]; }
    std::uint64_t bad_packets() const { return bad_packets_; }
    bool got_end_of_session() const { return got_end_; }

private:
    void drain(std::size_t line, std::int64_t now_ns, std::vector<Tick>& ready);

    std::vector<UdpSocket>     sockets_;
    std::vector<std::uint64_t> packets_;  // valid packets per line, including control messages
    FeedArbiter                arbiter_;
    std::uint64_t              bad_packets_ = 0;
    bool                       got_end_     = false;
    SeqNum                     end_seq_     = 0;
    std::unique_ptr<MdRecoveryClient> client_;
    std::unique_ptr<FeedRecovery>     recovery_;
    std::int64_t                      end_grace_ns_;
    StaleCallback                     on_stale_;
    bool                              stale_ = false;
};

}  // namespace oms
