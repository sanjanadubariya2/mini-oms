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

constexpr std::uint8_t kOeVersion    = 2;  // 2: time in force; leaves qty + reason in reports
constexpr std::size_t  kOeMaxMessage = 1'024;  // anything longer is a protocol error

enum class OeType : std::uint8_t {
    NewOrder   = 1,  // mini_oms -> exchange
    ExecReport = 2,  // exchange -> mini_oms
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

struct ExecReportMsg {
    OeHeader      hdr;
    ExecType      exec_type;
    std::uint64_t cl_ord_id;
    std::int64_t  last_qty;
    std::int64_t  last_px;
    std::int64_t  ts_ns;      // exchange time: the market tick the event happened on
    std::int64_t  leaves_qty; // still open after this event
    ExecReason    reason;     // Reject / Cancelled: why
};
#pragma pack(pop)

static_assert(std::is_trivially_copyable_v<NewOrderMsg> && sizeof(NewOrderMsg) == 31);
static_assert(std::is_trivially_copyable_v<ExecReportMsg> && sizeof(ExecReportMsg) == 46);

NewOrderMsg encode_new_order(const Order& o);
ExecReportMsg encode_exec_report(const ExecReport& r);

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
ExecReport decode_exec_report(const MsgView& m);

// Reassembles messages from a TCP byte stream.
class StreamDecoder {
public:
    void feed(const void* data, std::size_t n);

    // The next whole message, or nullopt until more bytes arrive.
    // Throws std::runtime_error on an impossible length or wrong version:
    // the stream can't be trusted after that, so drop the connection.
    std::optional<MsgView> next();

    std::size_t buffered() const { return buf_.size() - pos_; }

private:
    std::vector<unsigned char> buf_;
    std::size_t                pos_ = 0;  // start of the first unconsumed byte
};

}  // namespace oms
