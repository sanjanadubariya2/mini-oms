#pragma once

// Exchange side of the market-data feed: sends every tick on one or more UDP
// lines (A, B, ...). Each line can drop packets at random to simulate loss.

#include "types.h"
#include "udp.h"

#include <cstdint>
#include <random>
#include <string>
#include <vector>

namespace oms {

struct MdLineConfig {
    std::string   name      = "A";
    std::string   host      = "127.0.0.1";
    std::uint16_t port      = 30001;
    double        drop_prob = 0.0;  // 0..1, chance each tick is not sent on this line
    std::string   mcast_iface;      // non-empty: `host` is a multicast group, sent via this interface
};

struct MdLineStats {
    std::uint64_t sent    = 0;
    std::uint64_t dropped = 0;  // deliberately not sent (simulated loss)
    std::uint64_t errors  = 0;  // send() failed
};

class MdPublisher {
public:
    MdPublisher(const std::vector<MdLineConfig>& lines, std::uint64_t seed);

    void publish(const Tick& t);

    // Tells receivers the session is over and what the last seq was. Control
    // messages are never dropped, and are repeated in case the network loses one.
    void end_session(SeqNum last_seq, int repeats = 3);

    std::size_t line_count() const { return lines_.size(); }
    const MdLineConfig& config(std::size_t i) const { return lines_[i].config; }
    const MdLineStats& stats(std::size_t i) const { return lines_[i].stats; }

private:
    struct Line {
        MdLineConfig config;
        UdpSocket    socket;
        MdLineStats  stats;
    };

    std::vector<Line>                      lines_;
    std::mt19937_64                        rng_;
    std::uniform_real_distribution<double> uniform_{0.0, 1.0};
};

}  // namespace oms
