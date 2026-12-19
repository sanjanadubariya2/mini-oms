#pragma once

// mini_oms side of order entry: an OrderGateway that sends orders to the exchange process
// over TCP and reads its execution reports back.
//
// Two modes:
//   Anonymous (the 2-argument constructor, as before Phase 3): no Logon, no reconnect. If the
//     connection drops, the link is Failed for good.
//   Session (SessionConfig, Phase 3): starts with Logon{session_key, last_exec_id}. Then:
//     - heartbeats when nothing was sent for heartbeat_ms; the link is declared dead after
//       3 silent intervals (TCP alone can take minutes to notice a peer that vanished);
//     - on loss: link Down, reconnect with bounded exponential backoff
//       (backoff_initial_ms doubling up to backoff_max_ms, at most max_attempts in a row,
//       then Failed); every reconnect logs on with the highest exec id applied so far, and
//       the exchange replays what was missed before LogonAck;
//     - nothing is ever resent: an order sent while Down is not queued for later. It stays
//       in the OMS as UNCERTAIN until reconciliation (a STATUS request) settles it.
//
// TCP guarantees bytes arrive in order on one connection. It does not say whether the exchange
// processed an order whose connection then dropped, or whether a report it sent was read. That
// is what the session layer adds: identity across connections, replay by exec id, and order
// status. See docs/architecture.md (recovery).

#include "gateway.h"
#include "order_protocol.h"
#include "tcp.h"
#include "types.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace oms {

struct SessionConfig {
    std::uint64_t session_key        = 1;      // must be non-zero; same key = same exchange session
    std::uint32_t heartbeat_ms       = 500;    // 0 = no heartbeats / liveness check
    int           logon_timeout_ms   = 2'000;
    int           backoff_initial_ms = 50;
    int           backoff_max_ms     = 2'000;
    int           max_attempts       = 8;      // consecutive failed reconnects before giving up
    ExecId        resume_exec_id     = 0;      // after a restart: the highest exec id already applied
    bool          block_on_logon     = true;   // false: the constructor only sends Logon; the
                                               // caller pumps poll_reports() until link() is Up
                                               // (single-threaded tests driving both ends)
    const IoOps*  io                 = nullptr;  // nullptr = real system calls
};

struct GatewayStats {
    std::uint64_t logons          = 0;
    std::uint64_t reconnects      = 0;  // successful logons after the first
    std::uint64_t failed_attempts = 0;  // connect refused, logon timed out or refused
    std::uint64_t disconnects     = 0;
    std::uint64_t dead_peer       = 0;  // ...of those, detected by missing heartbeats
    std::uint64_t heartbeats_sent = 0;
    std::uint64_t sent_while_down = 0;  // requests dropped because the link was down (never resent)
    std::uint64_t status_requests = 0;
    std::uint64_t replayed        = 0;  // reports the exchange said it replayed
};

class TcpOrderGateway final : public OrderGateway {
public:
    // Anonymous session. Connects immediately; throws std::system_error if the exchange isn't there.
    TcpOrderGateway(const std::string& host, std::uint16_t port);
    // Logged-on session. Connects and logs on before returning (throws if either fails within
    // logon_timeout_ms). An UnknownSession answer is not an error: link().resumed is false.
    TcpOrderGateway(const std::string& host, std::uint16_t port, const SessionConfig& config);

    void send_order(const Order& order) override;
    void cancel_order(OrderId id) override;
    void replace_order(OrderId id, Qty new_qty, Price new_px) override;
    void poll_reports(std::vector<ExecReport>& out) override;
    bool wait_for_reports(int timeout_ms) override;
    int fd() const override { return conn_ ? conn_->fd() : -1; }

    LinkInfo link() const override;
    void request_status(OrderId id) override;
    std::size_t status_pending() const override { return status_pending_; }
    void service() override;

    bool disconnected() const { return state_ != State::Up; }
    ExecId last_exec_id() const { return last_exec_id_; }
    const LogonAck& last_ack() const { return last_ack_; }
    const GatewayStats& stats() const { return stats_; }
    const ConnStats* conn_stats() const { return conn_ ? &conn_->stats() : nullptr; }

    // The wait before reconnect attempt `attempt` (0-based): min(max, initial * 2^attempt).
    static int backoff_ms(const SessionConfig& c, int attempt);

    // Test hook: drop the connection now, as if the network failed.
    void drop_connection();

private:
    enum class State : std::uint8_t { LoggingOn, Up, Down, Failed };

    bool connect_and_logon(std::int64_t now);
    void lost(std::int64_t now, bool dead_peer);
    void read_available(std::vector<ExecReport>* out);
    template <typename Msg>
    bool send_msg(const Msg& m);

    std::string                   host_;
    std::uint16_t                 port_;
    bool                          session_mode_;
    SessionConfig                 cfg_;
    std::unique_ptr<BufferedConn> conn_;
    StreamDecoder                 decoder_;
    std::vector<unsigned char>    rx_;
    std::vector<ExecReport>       early_;  // reports read before anyone polled (e.g. replay during logon)

    State         state_ = State::Down;
    std::uint64_t epoch_ = 0;
    bool          resumed_ = true;
    bool          had_session_ = false;   // a logon has succeeded before (or we resume a journal)
    std::uint64_t instance_id_ = 0;       // the exchange instance of the last successful logon
    ExecId        last_exec_id_ = 0;
    LogonAck      last_ack_{};
    std::size_t   status_pending_ = 0;
    int           attempt_ = 0;
    std::int64_t  next_attempt_ns_ = 0;
    std::int64_t  logon_deadline_ns_ = 0;
    std::int64_t  last_rx_ns_ = 0;
    std::int64_t  last_tx_ns_ = 0;
    GatewayStats  stats_;
};

}  // namespace oms
