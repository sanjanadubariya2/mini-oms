#include "md_publisher.h"

#include "md_protocol.h"

#include <stdexcept>

namespace oms {

MdPublisher::MdPublisher(const std::vector<MdLineConfig>& lines, std::uint64_t seed) : rng_(seed) {
    if (lines.empty()) throw std::invalid_argument("need at least one market-data line");
    for (const MdLineConfig& c : lines) {
        if (c.drop_prob < 0.0 || c.drop_prob > 1.0) throw std::invalid_argument("drop probability must be in [0, 1]");
        lines_.push_back(Line{c, c.mcast_iface.empty() ? UdpSocket::sender(c.host, c.port)
                                                       : UdpSocket::multicast_sender(c.host, c.port, c.mcast_iface),
                              {}});
    }
}

void MdPublisher::publish(const Tick& t) {
    const MdPacket p = make_tick_packet(t);
    for (Line& line : lines_) {
        if (line.config.drop_prob > 0.0 && uniform_(rng_) < line.config.drop_prob) {
            ++line.stats.dropped;
            continue;
        }
        if (line.socket.send(&p, sizeof p)) {
            ++line.stats.sent;
        } else {
            ++line.stats.errors;
        }
    }
}

void MdPublisher::end_session(SeqNum last_seq, int repeats) {
    const MdPacket p = make_end_packet(last_seq);
    for (int i = 0; i < repeats; ++i) {
        for (Line& line : lines_) line.socket.send(&p, sizeof p);
    }
}

}  // namespace oms
