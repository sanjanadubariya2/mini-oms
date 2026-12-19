#pragma once

// Exchange side of order entry: a TCP server, one connection per trading session.
//
// Two fill models (FillModel):
//   Book (default): every session trades in ONE shared MatchingEngine (a limit order
//     book with synthetic depth). A session's order can fill against another session's
//     resting order; the maker's FILL goes to the maker's connection.
//   Touch (regression): each session has its own ExchangeSim, as before Phase 1.
// Either way an order fills against the market as it is *when the order arrives*, not
// when it was decided. Order ids are per session, like separate trading sessions on a
// real exchange.
//
// Session layer (Phase 3, protocol v4). A connection that starts with Logon gets a session
// that outlives the connection:
//   - identity: the client's session_key. A Logon with a known key re-attaches the session (a
//     still-attached older connection is drained of what it already sent, then dropped).
//   - replay: every report the session generated is kept; a Logon replays those after the
//     client's last_exec_id, then LogonAck(Resumed). A key this server does not know, with
//     last_exec_id > 0, gets LogonAck(UnknownSession): the exchange restarted and the client
//     cannot reconcile against it.
//   - dedup: a NewOrder whose client id the session already used is refused (REJECT
//     DuplicateId, exec id 0) and never reaches the engine, across reconnects and days.
//   - cancel on disconnect (default on): when the connection drops, the session's resting
//     orders are cancelled; the CANCELLED reports are kept for the replay.
//   - health: heartbeats at the interval the client asked for when nothing else was sent;
//     a connection silent for 3 intervals is dropped.
//   - order status: StatusRequest is answered with a STATUS report from the engine.
// A connection whose first message is not Logon is an anonymous session, as before Phase 3:
// no replay, no dedup at this layer; on disconnect its resting orders are cancelled silently.
//
// I/O never blocks (BufferedConn): a client that stops reading is dropped once its output
// queue passes max_queued, instead of stalling every other session and the feed (B5).
//
// Single-threaded: call poll() / on_tick() (or append_fds() / handle()) from one loop.

#include "exchange_sim.h"
#include "matching_engine.h"
#include "order_protocol.h"
#include "tcp.h"
#include "types.h"

#include <poll.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

namespace oms {

struct OrderServerStats {
    std::uint64_t sessions_opened = 0;  // connections accepted
    std::uint64_t sessions_closed = 0;  // connections closed
    std::uint64_t orders          = 0;
    std::uint64_t fills           = 0;
    std::uint64_t rejects         = 0;
    std::uint64_t cancels         = 0;
    std::uint64_t cancel_requests = 0;
    std::uint64_t replace_requests = 0;
    std::uint64_t replaces        = 0;
    std::uint64_t cancel_rejects  = 0;
    std::uint64_t protocol_errors = 0;
    // Phase 3
    std::uint64_t logons          = 0;
    std::uint64_t resumes         = 0;  // logons that re-attached a known session
    std::uint64_t unknown_session_logons = 0;
    std::uint64_t replayed_reports = 0;
    std::uint64_t duplicate_orders = 0;  // NewOrder with a client id the session had used
    std::uint64_t status_requests = 0;
    std::uint64_t heartbeats_sent = 0;
    std::uint64_t dead_peers      = 0;   // dropped after 3 silent heartbeat intervals
    std::uint64_t slow_consumers  = 0;   // dropped because their output queue overflowed
    std::uint64_t cod_cancels     = 0;   // resting orders cancelled because their session disconnected
};

struct OrderServerConfig {
    std::string   bind_ip   = "127.0.0.1";
    FillModel     model     = FillModel::Book;
    BookConfig    book;
    bool          cancel_on_disconnect = true;
    std::uint64_t instance_id = 0;            // 0 = derived from the clock at start-up
    std::size_t   max_queued  = 4u << 20;     // per connection, bytes
    const IoOps*  io          = nullptr;      // nullptr = real system calls (tests inject faults)
};

class OrderServer {
public:
    explicit OrderServer(std::uint16_t port, const std::string& bind_ip = "127.0.0.1",
                         FillModel model = FillModel::Book, const BookConfig& book = {});
    OrderServer(std::uint16_t port, const OrderServerConfig& config);

    // The market moved: every session sees it (resting orders may fill).
    void on_tick(const Tick& t);

    // Accepts connections, reads orders, matches them and sends the reports.
    // Waits up to `timeout` for something to happen (0 = just check).
    void poll(std::chrono::nanoseconds timeout);

    // The same, split for an outside event loop: add this server's descriptors, wait, then
    // hand back the slice of results that append_fds added (in the same order).
    void append_fds(std::vector<pollfd>& fds) const;
    void handle(const pollfd* fds, std::size_t n);

    std::uint16_t port() const { return listener_.local_port(); }
    std::size_t sessions() const { return conns_.size(); }  // open connections
    std::size_t known_sessions() const { return recs_.size(); }
    std::uint64_t instance_id() const { return instance_id_; }
    FillModel fill_model() const { return model_; }
    const MatchingEngine* engine() const { return engine_.get(); }  // null in Touch mode
    // Fault injection: closes every order connection now, as a network failure would. Logged-on
    // sessions keep their state (and lose their resting orders if cancel_on_disconnect).
    std::size_t drop_connections();
    const OrderServerStats& stats() const { return stats_; }

private:
    struct Conn;
    struct SessionRec {
        std::uint64_t                key = 0;
        bool                         anonymous = false;
        SessionId                    book_session = 0;  // Book mode
        std::unique_ptr<ExchangeSim> sim;               // Touch mode
        std::vector<ExecReport>      log;               // every report, for replay (not anonymous)
        std::vector<std::uint8_t>    seen;              // client ids used (index = id)
        std::unordered_set<OrderId>  seen_big;          // ids too large for `seen`
        Conn*                        conn = nullptr;    // attached connection, if any
    };
    struct Conn {
        explicit Conn(BufferedConn c) : link(std::move(c)) {}
        BufferedConn               link;
        StreamDecoder              decoder;
        std::vector<unsigned char> rx;
        SessionRec*                rec = nullptr;
        bool                       logged_on = false;
        bool                       spoke = false;  // has sent at least one message
        std::uint32_t              heartbeat_ms = 0;
        std::int64_t               last_rx_ns = 0;
        std::int64_t               last_tx_ns = 0;
        bool                       dead = false;   // to be removed
    };

    void accept_all();
    void handle_readable(Conn& c);
    void on_message(Conn& c, const MsgView& m);
    void on_logon(Conn& c, const Logon& l);
    SessionRec& new_session(std::uint64_t key, bool anonymous);
    bool mark_seen(SessionRec& r, OrderId id);  // false if already used
    void send(Conn& c, const ExecReport& r);
    template <typename Msg>
    void send_msg(Conn& c, const Msg& m);
    void flush(SessionRec& r);
    void flush_all();
    void detach(Conn& c);
    void timers();
    void remove_closed();

    TcpSocket                                listener_;
    FillModel                                model_;
    OrderServerConfig                        config_;
    std::uint64_t                            instance_id_;
    std::unique_ptr<MatchingEngine>          engine_;  // Book mode: the shared book
    std::vector<std::unique_ptr<Conn>>       conns_;
    std::vector<std::unique_ptr<SessionRec>> recs_;
    bool                                     has_tick_ = false;
    Tick                                     last_tick_{};
    OrderServerStats                         stats_;

    std::vector<ExecReport>    reports_;  // reused buffers
    std::vector<unsigned char> out_;
    mutable std::vector<pollfd> fds_;
};

}  // namespace oms
