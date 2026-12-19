#pragma once

// Market-data recovery (Phase 3). The UDP feed is fast and lossy; this is the slow, reliable
// side channel a real venue offers next to it (typically a TCP retransmission server and a
// snapshot / "refresh" channel). Simulated here, on 127.0.0.1:
//
//   MdRecoveryServer   in the exchange: keeps the last `window` published ticks in a ring and
//                      answers RetransmitRequest{from, count} with the ticks, and
//                      SnapshotRequest with the latest market state.
//   MdRecoveryClient   in mini_oms: the TCP connection to it (RecoveryChannel).
//   FeedRecovery       the state machine on top of the A/B arbiter (Hold policy):
//
//       Live --hole outlived the A/B wait--> Retransmitting --all ticks back--> Live
//                                                 | refused (out of window / too large),
//                                                 | timed out, buffer overflowed, link lost
//                                                 v
//                                            Snapshotting --snapshot--> Live (gap counted lost)
//                                                 | failed / timed out / older than the hole
//                                                 v
//                                               Stale --snapshot retry succeeds--> Live
//
//   While Stale the market state cannot be trusted: FeedHandler is told, MarketState.valid is
//   false and strategies do not trade. Ticks still flow (bounded by the arbiter's buffer) so
//   bookkeeping goes on.
//
// What a snapshot means here: each tick of this feed is a full top-of-book state plus the bar
// volume since the previous tick. The latest tick therefore restores prices exactly, but the
// volume of every tick that was never recovered is gone (it is counted as lost). A real
// incremental book feed would need the snapshot to rebuild the whole book; same idea.
//
// Wire format: the order-entry framing (OeHeader: u16 length, u8 type, u8 version) with its
// own version (kMdRecVersion) and message types 32 and up, so a stray order-entry client is
// refused by the version check.

#include "feed_arbiter.h"
#include "order_protocol.h"
#include "tcp.h"
#include "types.h"

#include <poll.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace oms {

constexpr std::uint8_t kMdRecVersion = 1;

enum class MdRecType : std::uint8_t {
    RetransmitRequest = 32,
    SnapshotRequest   = 33,
    RecoveredTick     = 34,
    RetransmitDone    = 35,
    Snapshot          = 36,
};

enum class RecoveryStatus : std::uint8_t { Ok = 1, OutOfWindow = 2, TooLarge = 3, Empty = 4, Unavailable = 5 };
const char* to_string(RecoveryStatus s);

#pragma pack(push, 1)
struct RetransmitRequestMsg {
    OeHeader      hdr;
    std::uint32_t req_id;
    SeqNum        from;
    std::uint32_t count;
};
struct SnapshotRequestMsg {
    OeHeader      hdr;
    std::uint32_t req_id;
};
struct RecoveredTickMsg {
    OeHeader      hdr;
    std::uint32_t req_id;
    Tick          tick;
};
struct RetransmitDoneMsg {
    OeHeader       hdr;
    std::uint32_t  req_id;
    RecoveryStatus status;
    std::uint32_t  count;      // ticks sent
    SeqNum         first_kept; // the oldest seq the server still has (0 = none)
    SeqNum         last_seq;   // the newest it has published
};
struct SnapshotMsg {
    OeHeader       hdr;
    std::uint32_t  req_id;
    RecoveryStatus status;
    Tick           tick;       // the latest published tick (valid when status is Ok)
};
#pragma pack(pop)
static_assert(sizeof(RetransmitRequestMsg) == 20 && sizeof(SnapshotRequestMsg) == 8 && sizeof(RecoveredTickMsg) == 52 &&
                  sizeof(RetransmitDoneMsg) == 29 && sizeof(SnapshotMsg) == 53,
              "md recovery wire sizes");

// ---------------------------------------------------------------- the channel interface

class RecoveryChannel {
public:
    virtual ~RecoveryChannel() = default;
    // False if the request could not be sent (no connection).
    virtual bool request_retransmit(std::uint32_t req_id, SeqNum from, std::uint32_t count) = 0;
    virtual bool request_snapshot(std::uint32_t req_id) = 0;
};

// ---------------------------------------------------------------- state machine

enum class FeedState : std::uint8_t { Live, Retransmitting, Snapshotting, Stale };
const char* to_string(FeedState s);

struct FeedRecoveryConfig {
    std::int64_t  ab_wait_ns         = 10'000'000;   // give the other line this long before asking
    std::int64_t  request_timeout_ns = 250'000'000;  // a request unanswered this long has failed
    std::int64_t  snapshot_retry_ns  = 500'000'000;  // while Stale
    std::uint32_t max_retransmit     = 10'000;       // bigger holes go straight to a snapshot
};

struct FeedRecoveryStats {
    std::uint64_t retransmit_requests = 0;
    std::uint64_t retransmit_ok       = 0;
    std::uint64_t retransmit_failed   = 0;  // refused, timed out, or the link dropped
    std::uint64_t recovered_ticks     = 0;  // missing ticks filled by retransmission
    std::uint64_t snapshot_requests   = 0;
    std::uint64_t snapshots_applied   = 0;
    std::uint64_t snapshot_failed     = 0;
    std::uint64_t timeouts            = 0;
    std::uint64_t stale_episodes      = 0;
    std::uint64_t snapshot_too_old    = 0;  // a snapshot older than the missing data: cannot rebuild
    std::uint64_t recoveries          = 0;  // episodes that ended back in Live
    std::int64_t  last_recovery_ns    = 0;  // hole first seen -> Live
    std::int64_t  max_recovery_ns     = 0;
    std::int64_t  total_recovery_ns   = 0;
};

class FeedRecovery {
public:
    FeedRecovery(FeedArbiter& arbiter, RecoveryChannel& channel, const FeedRecoveryConfig& config = {});

    // Run after every batch of packets and on every timer tick: starts, times out and
    // escalates requests. Ticks it releases go to `out`.
    void on_timer(std::int64_t now_ns, std::vector<Tick>& out);
    // The session's last seq became known (EndOfSession): a missing tail is a hole too.
    void set_last_seq(SeqNum last_seq, std::int64_t now_ns);

    // From the channel.
    void on_recovered(std::uint32_t req_id, const Tick& t, std::vector<Tick>& out);
    void on_retransmit_done(std::uint32_t req_id, RecoveryStatus status, std::int64_t now_ns, std::vector<Tick>& out);
    void on_snapshot(std::uint32_t req_id, RecoveryStatus status, const Tick& t, std::int64_t now_ns,
                     std::vector<Tick>& out);
    void on_channel_lost(std::int64_t now_ns, std::vector<Tick>& out);

    FeedState state() const { return state_; }
    bool stale() const { return state_ == FeedState::Stale; }
    bool busy() const { return state_ != FeedState::Live || arbiter_.pending() > 0; }  // wake often
    const FeedRecoveryStats& stats() const { return stats_; }

private:
    void start_retransmit(SeqRange h, std::int64_t now);
    void start_snapshot(std::int64_t now);
    bool send_snapshot_request();
    void back_to_live(std::int64_t now);
    void enter_stale(std::int64_t now);

    FeedArbiter&       arbiter_;
    RecoveryChannel&   channel_;
    FeedRecoveryConfig cfg_;
    FeedState          state_ = FeedState::Live;
    std::uint32_t      req_id_ = 0;        // the outstanding request (0 = none)
    std::uint32_t      next_req_ = 0;
    SeqRange           asked_{};
    std::uint64_t      overflows_at_ask_ = 0;
    SeqNum             snap_must_reach_ = 0;  // a snapshot older than this cannot fill the hole
    std::int64_t       deadline_ns_ = 0;   // for the outstanding request; Stale: next retry
    std::int64_t       episode_start_ns_ = 0;
    SeqNum             last_seq_ = 0;      // 0 = not known yet
    std::int64_t       last_seq_at_ns_ = 0;
    FeedRecoveryStats  stats_;
};

// ---------------------------------------------------------------- exchange side

struct MdRecoveryServerStats {
    std::uint64_t connections         = 0;
    std::uint64_t retransmit_requests = 0;
    std::uint64_t ticks_resent        = 0;
    std::uint64_t out_of_window       = 0;
    std::uint64_t too_large           = 0;
    std::uint64_t snapshots           = 0;
    std::uint64_t refused             = 0;  // snapshots refused while disabled (tests)
    std::uint64_t protocol_errors     = 0;
};

class MdRecoveryServer {
public:
    MdRecoveryServer(std::uint16_t port, std::size_t window = 65'536, std::uint32_t max_count = 10'000,
                     const std::string& bind_ip = "127.0.0.1");

    void record(const Tick& t);  // every published tick, in seq order, before it is sent
    void poll(std::chrono::nanoseconds timeout);
    void append_fds(std::vector<pollfd>& fds) const;
    void handle(const pollfd* fds, std::size_t n);  // the slice append_fds filled

    void set_snapshots_enabled(bool on) { snapshots_enabled_ = on; }  // tests: a broken snapshot service
    std::uint16_t port() const { return listener_.local_port(); }
    std::size_t clients() const { return conns_.size(); }
    SeqNum first_kept() const;
    SeqNum last_seq() const { return last_seq_; }
    const MdRecoveryServerStats& stats() const { return stats_; }

private:
    struct Conn {
        explicit Conn(BufferedConn l) : link(std::move(l)), decoder(kMdRecVersion) {}
        BufferedConn               link;
        StreamDecoder              decoder;
        std::vector<unsigned char> rx;
        bool                       dead = false;
    };
    void serve(Conn& c);

    TcpSocket                          listener_;
    std::size_t                        window_;
    std::uint32_t                      max_count_;
    std::vector<Tick>                  ring_;
    SeqNum                             first_seq_ = 0;  // first seq ever recorded
    SeqNum                             last_seq_ = 0;
    bool                               snapshots_enabled_ = true;
    std::vector<std::unique_ptr<Conn>> conns_;
    std::vector<unsigned char>         out_;
    mutable std::vector<pollfd>        fds_;
    MdRecoveryServerStats              stats_;
};

// ---------------------------------------------------------------- trading side

class MdRecoveryClient final : public RecoveryChannel {
public:
    // Connects lazily, on the first request (and again after the connection drops).
    MdRecoveryClient(const std::string& host, std::uint16_t port);

    bool request_retransmit(std::uint32_t req_id, SeqNum from, std::uint32_t count) override;
    bool request_snapshot(std::uint32_t req_id) override;

    int fd() const { return conn_ ? conn_->fd() : -1; }
    short poll_events() const { return conn_ ? conn_->poll_events() : 0; }
    // Reads and dispatches every complete response to `rec`.
    void on_ready(short revents, FeedRecovery& rec, std::int64_t now_ns, std::vector<Tick>& out);
    bool connected() const { return conn_ && !conn_->closed(); }
    std::uint64_t connects() const { return connects_; }

private:
    bool ensure_connected();
    template <typename Msg>
    bool send_msg(const Msg& m);

    std::string                   host_;
    std::uint16_t                 port_;
    std::unique_ptr<BufferedConn> conn_;
    StreamDecoder                 decoder_{kMdRecVersion};
    std::vector<unsigned char>    rx_;
    std::uint64_t                 connects_ = 0;
};

}  // namespace oms
