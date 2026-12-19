#pragma once

// Order-entry wire format, mini_oms <-> exchange over TCP.
//
// Every message starts with a 4-byte header whose `length` is the size of the
// whole message, header included. TCP is a byte stream, not a message stream:
// one read can return half a message, or three and a bit. StreamDecoder
// collects bytes and hands out whole messages.
//
// Binary and fixed-size per type (like NSE's or BSE's native protocols), not
// FIX tag=value text: no parsing, and a message is a memcpy.
// Byte order is the host's (little-endian on both ends here).

#include "types.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <type_traits>
#include <vector>

namespace oms {

// Versions. A peer speaking another version is a protocol error (the connection is dropped):
// both programs are built from this repo, so they are upgraded together. Migration:
//   1 -> 2 (Phase 1): NewOrder +tif; ExecReport +leaves_qty +reason.
//   2 -> 3 (Phase 2): CancelRequest, ReplaceRequest, CancelReject added; ExecReport +exch_order_id
//                     +exec_id +cum_qty +order_qty +limit_px. NewOrder is unchanged in layout.
//   3 -> 4 (Phase 3): session layer: Logon, LogonAck, Heartbeat, StatusRequest; ExecReport may carry
//                     exec type STATUS (the answer to a StatusRequest). Other layouts unchanged.
constexpr std::uint8_t kOeVersion    = 4;
constexpr std::size_t  kOeMaxMessage = 1'024;  // anything longer is a protocol error

enum class OeType : std::uint8_t {
    NewOrder       = 1,  // mini_oms -> exchange
    ExecReport     = 2,  // exchange -> mini_oms
    CancelRequest  = 3,  // mini_oms -> exchange
    ReplaceRequest = 4,  // mini_oms -> exchange
    CancelReject   = 5,  // exchange -> mini_oms: a cancel or replace was refused
    Logon          = 6,  // mini_oms -> exchange: first message of a session (Phase 3)
    LogonAck       = 7,  // exchange -> mini_oms: after any replayed reports
    Heartbeat      = 8,  // both ways, when nothing else has been sent for a heartbeat interval
    StatusRequest  = 9,  // mini_oms -> exchange: answered by an ExecReport with exec type STATUS
};

// How the exchange answered a Logon.
enum class LogonStatus : std::uint8_t {
    New            = 1,  // a new session (the client asked to resume nothing)
    Resumed        = 2,  // known session: every report after last_exec_id was replayed before this ack
    UnknownSession = 3,  // the client asked to resume a session this exchange does not know (e.g. restarted)
};

#pragma pack(push, 1)
struct OeHeader {
    std::uint16_t length;   // whole message, header included
    OeType        type;
    std::uint8_t  version;
};

struct NewOrderMsg {
    OeHeader      hdr;
    std::uint64_t cl_ord_id;  // the OMS order id, echoed back in every report
    Side          side;
    OrderType     ord_type;
    std::int64_t  qty;
    std::int64_t  limit_px;
    TimeInForce   tif;
};

// Cancel the rest of an order. One request per order at a time (the OMS enforces it), so
// the order's own client id identifies the request; FIX instead gives every cancel/replace
// its own ClOrdID and links it with OrigClOrdID.
struct CancelRequestMsg {
    OeHeader      hdr;
    std::uint64_t cl_ord_id;
};
// Change a resting limit order. new_qty is the new *total* order quantity (FIX OrderQty
// semantics: it includes what has already filled), so it must be above the filled quantity.
struct ReplaceRequestMsg {
    OeHeader      hdr;
    std::uint64_t cl_ord_id;
    std::int64_t  new_qty;
    std::int64_t  new_px;
};
struct ExecReportMsg {
    OeHeader      hdr;
    ExecType      exec_type;      // ACK, FILL, REJECT, CANCELLED, REPLACED (never CANCEL_REJECT)
    std::uint64_t cl_ord_id;
    std::uint64_t exch_order_id;  // 0 for a REJECT of an order the exchange never accepted
    std::uint64_t exec_id;        // unique per exchange event, increasing
    std::int64_t  last_qty;
    std::int64_t  last_px;
    std::int64_t  cum_qty;        // filled so far
    std::int64_t  leaves_qty;     // still open after this event
    std::int64_t  order_qty;      // current order quantity (changes on REPLACED)
    std::int64_t  limit_px;       // current limit (changes on REPLACED)
    std::int64_t  ts_ns;          // exchange time: the market tick the event happened on
    ExecReason    reason;         // Reject / Cancelled: why
};
struct CancelRejectMsg {
    OeHeader      hdr;
    std::uint64_t cl_ord_id;
    std::uint64_t exch_order_id;
    std::uint64_t exec_id;
    ResponseTo    response_to;    // Cancel or Replace
    ExecReason    reason;         // TooLateToCancel, UnknownOrder, InvalidReplace, InvalidQty, ...
    std::int64_t  ts_ns;
};
#pragma pack(pop)

static_assert(std::is_trivially_copyable_v<NewOrderMsg> && sizeof(NewOrderMsg) == 31);
static_assert(std::is_trivially_copyable_v<CancelRequestMsg> && sizeof(CancelRequestMsg) == 12);
static_assert(std::is_trivially_copyable_v<ReplaceRequestMsg> && sizeof(ReplaceRequestMsg) == 28);
static_assert(std::is_trivially_copyable_v<ExecReportMsg> && sizeof(ExecReportMsg) == 86);
static_assert(std::is_trivially_copyable_v<CancelRejectMsg> && sizeof(CancelRejectMsg) == 38);

#pragma pack(push, 1)
// Session layer (v4). session_key names the session across reconnects; last_exec_id is the
// highest exec id the client has applied (0 = none): the exchange replays everything after it.
struct LogonMsg {
    OeHeader      hdr;
    std::uint64_t session_key;
    std::uint64_t last_exec_id;
    std::uint32_t heartbeat_ms;
};
struct LogonAckMsg {
    OeHeader      hdr;
    LogonStatus   status;
    std::uint64_t instance_id;   // changes when the exchange process restarts
    std::uint32_t replayed;      // reports replayed before this ack
    std::uint32_t heartbeat_ms;
};
struct HeartbeatMsg {
    OeHeader     hdr;
    std::int64_t ts_ns;
};
struct StatusRequestMsg {
    OeHeader      hdr;
    std::uint64_t cl_ord_id;
};
#pragma pack(pop)
static_assert(std::is_trivially_copyable_v<LogonMsg> && sizeof(LogonMsg) == 24);
static_assert(std::is_trivially_copyable_v<LogonAckMsg> && sizeof(LogonAckMsg) == 21);
static_assert(sizeof(HeartbeatMsg) == 12 && sizeof(StatusRequestMsg) == 12);

struct Logon {
    std::uint64_t session_key  = 0;
    ExecId        last_exec_id = 0;
    std::uint32_t heartbeat_ms = 0;
};
struct LogonAck {
    LogonStatus   status       = LogonStatus::New;
    std::uint64_t instance_id  = 0;
    std::uint32_t replayed     = 0;
    std::uint32_t heartbeat_ms = 0;
};

LogonMsg encode_logon(const Logon& l);
LogonAckMsg encode_logon_ack(const LogonAck& a);
HeartbeatMsg encode_heartbeat(std::int64_t ts_ns);
StatusRequestMsg encode_status_request(OrderId id);

struct ReplaceRequest {
    OrderId id      = 0;
    Qty     new_qty = 0;
    Price   new_px  = 0;
};

NewOrderMsg encode_new_order(const Order& o);
CancelRequestMsg encode_cancel_request(OrderId id);
ReplaceRequestMsg encode_replace_request(const ReplaceRequest& r);
ExecReportMsg encode_exec_report(const ExecReport& r);      // r.type must not be CancelReject
CancelRejectMsg encode_cancel_reject(const ExecReport& r);  // r.type must be CancelReject
// Appends the wire form of any report (ExecReportMsg or CancelRejectMsg) to out.
void append_report(const ExecReport& r, std::vector<unsigned char>& out);

// One whole message inside a StreamDecoder's buffer.
// Valid until the decoder is next fed.
struct MsgView {
    OeType               type;
    const unsigned char* data;  // starts at the header
    std::size_t          len;
};

// Decode a message of the right type. Throw std::runtime_error if the size
// or any enum value is wrong.
Order decode_new_order(const MsgView& m);
OrderId decode_cancel_request(const MsgView& m);
Logon decode_logon(const MsgView& m);
LogonAck decode_logon_ack(const MsgView& m);
OrderId decode_status_request(const MsgView& m);
ReplaceRequest decode_replace_request(const MsgView& m);
// ExecReportMsg or CancelRejectMsg -> ExecReport (type CancelReject for the latter).
ExecReport decode_exec_report(const MsgView& m);

// Reassembles messages from a TCP byte stream.
class StreamDecoder {
public:
    explicit StreamDecoder(std::uint8_t version = kOeVersion) : version_(version) {}

    void feed(const void* data, std::size_t n);

    // The next whole message, or nullopt until more bytes arrive.
    // Throws std::runtime_error on an impossible length or wrong version:
    // the stream can't be trusted after that, so drop the connection.
    std::optional<MsgView> next();

    std::size_t buffered() const { return buf_.size() - pos_; }

private:
    std::vector<unsigned char> buf_;
    std::size_t                pos_ = 0;  // start of the first unconsumed byte
    std::uint8_t               version_;
};

}  // namespace oms
