#pragma once

// Exchange side of order entry: a TCP server, one session per connection.
//
// Two fill models (FillModel):
//   Book (default): every session trades in ONE shared MatchingEngine (a limit order
//     book with synthetic depth). A session's order can fill against another session's
//     resting order; the maker's FILL goes to the maker's connection.
//   Touch (regression): each session has its own ExchangeSim, as before Phase 1.
// Either way an order fills against the market as it is *when the order arrives*, not
// when it was decided. Order ids are per session, like separate trading sessions on a
// real exchange. When a session disconnects, its resting orders are cancelled.
//
// Single-threaded: call poll() and on_tick() from one loop.

#include "exchange_sim.h"
#include "matching_engine.h"
#include "order_protocol.h"
#include "tcp.h"
#include "types.h"

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace oms {

struct OrderServerStats {
    std::uint64_t sessions_opened = 0;
    std::uint64_t sessions_closed = 0;
    std::uint64_t orders          = 0;
    std::uint64_t fills           = 0;
    std::uint64_t rejects         = 0;
    std::uint64_t cancels         = 0;
    std::uint64_t cancel_requests = 0;
    std::uint64_t replace_requests = 0;
    std::uint64_t replaces        = 0;
    std::uint64_t cancel_rejects  = 0;
    std::uint64_t protocol_errors = 0;
};

class OrderServer {
public:
    explicit OrderServer(std::uint16_t port, const std::string& bind_ip = "127.0.0.1",
                         FillModel model = FillModel::Book, const BookConfig& book = {});

    // The market moved: every session sees it (resting orders may fill).
    void on_tick(const Tick& t);

    // Accepts connections, reads orders, matches them and sends the reports.
    // Waits up to `timeout` for something to happen (0 = just check).
    void poll(std::chrono::nanoseconds timeout);

    std::uint16_t port() const { return listener_.local_port(); }
    std::size_t sessions() const { return sessions_.size(); }
    FillModel fill_model() const { return model_; }
    const MatchingEngine* engine() const { return engine_.get(); }  // null in Touch mode
    const OrderServerStats& stats() const { return stats_; }

private:
    struct Session {
        explicit Session(TcpSocket s) : socket(std::move(s)) {}
        TcpSocket     socket;
        StreamDecoder decoder;
        ExchangeSim   engine;           // Touch mode only
        SessionId     book_session = 0; // Book mode: this connection's session in engine_
        bool          closed = false;
    };

    void accept_all();
    void handle_readable(Session& s);
    void flush(Session& s);
    void flush_all();
    void remove_closed();

    TcpSocket                             listener_;
    FillModel                             model_;
    std::unique_ptr<MatchingEngine>       engine_;  // Book mode: the shared book
    std::vector<std::unique_ptr<Session>> sessions_;
    bool                                  has_tick_ = false;
    Tick                                  last_tick_{};
    OrderServerStats                      stats_;

    std::vector<ExecReport>    reports_;  // reused buffers
    std::vector<unsigned char> out_;
};

}  // namespace oms
