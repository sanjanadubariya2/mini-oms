#pragma once

// Trading side of the market-data feed: listens on one UDP port per line,
// decodes packets, arbitrates A/B and hands ticks on in sequence order.
// This is the network half of Box 1; FeedHandler is the normalizing half.

#include "feed_arbiter.h"
#include "types.h"
#include "udp.h"

#include <cstdint>
#include <functional>
#include <vector>

namespace oms {

class MdReceiver {
public:
    // One socket per port, bound on 127.0.0.1. Port 0 picks a free port.
    explicit MdReceiver(const std::vector<std::uint16_t>& ports, std::int64_t gap_timeout_ns = 10'000'000);

    // Receives until the session ends, calling on_tick for each tick in order.
    // The session ends on an EndOfSession message, or after idle_timeout_ms
    // with no packets once data has started (in case every EndOfSession was
    // lost). Returns false if no packet at all arrived within
    // first_packet_timeout_ms (0 = wait forever).
    bool run(const std::function<void(const Tick&)>& on_tick, int first_packet_timeout_ms = 0,
             int idle_timeout_ms = 2'000);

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
};

}  // namespace oms
