#pragma once

// Every message that crosses a box boundary in the pipeline lives here, so the
// boxes depend on this file and not on each other:
//
//   Exchange --Tick--> FeedHandler --MarketState--> Strategy --OrderIntent--> Risk
//   Risk --OrderIntent--> Execution --Order--> Exchange --ExecReport--> OMS
//   OMS --PositionView--> Strategy, Risk

#include <cstdint>
#include <string>
#include <type_traits>

namespace oms {

// ---------------------------------------------------------------------------
// Scalar types
//
// Prices are integer paise (1 rupee = 100 paise). Never store money as double:
// 0.1 + 0.2 != 0.3 in binary floating point, and exchanges quote in integer ticks.
// ---------------------------------------------------------------------------
using Price       = std::int64_t;   // paise (also used for P&L and notional)
using Qty         = std::int64_t;   // shares
using OrderId     = std::uint64_t;
using SeqNum      = std::uint64_t;
using TimestampNs = std::int64_t;   // nanoseconds since Unix epoch, UTC

constexpr Price kPaisePerRupee = 100;

enum class Side : std::uint8_t { Buy, Sell };
enum class OrderType : std::uint8_t { Market, Limit };
enum class OrderStatus : std::uint8_t { New, Acked, PartiallyFilled, Filled, Rejected };
enum class ExecType : std::uint8_t { Ack, Fill, Reject };

// ---------------------------------------------------------------------------
// Exchange -> Feed Handler: one market-data update
//
// Packed and trivially copyable so that in Phase 4 it can be sent over UDP as
// raw bytes (memcpy in, memcpy out) with no serialization library.
// Copy fields out before passing them by reference (std::min etc.): binding a
// reference to a packed field is not allowed.
// ---------------------------------------------------------------------------
#pragma pack(push, 1)
struct Tick {
    SeqNum        seq;      // strictly increasing; a jump means a dropped packet
    TimestampNs   ts_ns;    // exchange timestamp
    Price         bid;
    Price         ask;
    Price         last;
    std::uint32_t volume;   // volume traded since the previous tick
};
#pragma pack(pop)

static_assert(std::is_trivially_copyable_v<Tick>, "Tick must be memcpy-able for the wire");
static_assert(sizeof(Tick) == 44, "Tick wire size changed: update exchange and feed handler together");

// ---------------------------------------------------------------------------
// Feed Handler -> Strategy, Risk: the clean, normalized view of the market
// ---------------------------------------------------------------------------
struct MarketState {
    bool        valid        = false;  // false until the first good tick
    SeqNum      last_seq     = 0;
    TimestampNs ts_ns        = 0;
    Price       bid          = 0;
    Price       ask          = 0;
    Price       last         = 0;
    Qty         cum_volume   = 0;
    Price       cum_notional = 0;      // sum(last * volume), for market VWAP

    Price mid() const { return (bid + ask) / 2; }
    Price spread() const { return ask - bid; }
    Price vwap() const { return cum_volume > 0 ? (cum_notional + cum_volume / 2) / cum_volume : last; }
};

// ---------------------------------------------------------------------------
// Strategy -> Risk -> Execution
// ---------------------------------------------------------------------------
struct OrderIntent {
    Side      side     = Side::Buy;
    OrderType type     = OrderType::Market;
    Qty       qty      = 0;
    Price     limit_px = 0;   // ignored for Market orders
};

// ---------------------------------------------------------------------------
// Execution -> Exchange, and the OMS's record of each order
// ---------------------------------------------------------------------------
struct Order {
    OrderId     id         = 0;
    Side        side       = Side::Buy;
    OrderType   type       = OrderType::Market;
    Qty         qty        = 0;
    Price       limit_px   = 0;
    Qty         filled_qty = 0;
    OrderStatus status     = OrderStatus::New;
    TimestampNs created_ns = 0;

    Qty remaining() const { return qty - filled_qty; }
    bool is_open() const {
        return status == OrderStatus::New || status == OrderStatus::Acked ||
               status == OrderStatus::PartiallyFilled;
    }
};

// ---------------------------------------------------------------------------
// Exchange -> OMS: what happened to an order
// ---------------------------------------------------------------------------
struct ExecReport {
    ExecType    type     = ExecType::Ack;
    OrderId     order_id = 0;
    Qty         last_qty = 0;   // Fill only: shares in this fill
    Price       last_px  = 0;   // Fill only: price of this fill
    TimestampNs ts_ns    = 0;
};

// OMS fill log entry (written to results/fills.csv)
struct Fill {
    OrderId     order_id = 0;
    Side        side     = Side::Buy;
    Qty         qty      = 0;
    Price       px       = 0;
    TimestampNs ts_ns    = 0;
};

// ---------------------------------------------------------------------------
// OMS -> Strategy, Risk: current position and P&L
// ---------------------------------------------------------------------------
struct PositionView {
    Qty   position       = 0;   // + long, - short
    Qty   open_buy_qty   = 0;   // sent but not yet filled or rejected
    Qty   open_sell_qty  = 0;
    Price avg_px         = 0;   // average entry price of the open position
    Price realized_pnl   = 0;
    Price unrealized_pnl = 0;   // open position marked to the last price

    Price total_pnl() const { return realized_pnl + unrealized_pnl; }
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
inline const char* to_string(Side s) { return s == Side::Buy ? "BUY" : "SELL"; }

inline const char* to_string(OrderType t) { return t == OrderType::Market ? "MARKET" : "LIMIT"; }

inline const char* to_string(OrderStatus s) {
    switch (s) {
        case OrderStatus::New:             return "NEW";
        case OrderStatus::Acked:           return "ACKED";
        case OrderStatus::PartiallyFilled: return "PARTIALLY_FILLED";
        case OrderStatus::Filled:          return "FILLED";
        case OrderStatus::Rejected:        return "REJECTED";
    }
    return "UNKNOWN";
}

inline const char* to_string(ExecType t) {
    switch (t) {
        case ExecType::Ack:    return "ACK";
        case ExecType::Fill:   return "FILL";
        case ExecType::Reject: return "REJECT";
    }
    return "UNKNOWN";
}

// 245005 -> "2450.05", -5 -> "-0.05"
inline std::string format_price(Price p) {
    const bool neg = p < 0;
    const std::uint64_t a = neg ? static_cast<std::uint64_t>(-(p + 1)) + 1 : static_cast<std::uint64_t>(p);
    const std::uint64_t paise = a % kPaisePerRupee;
    std::string out = neg ? "-" : "";
    out += std::to_string(a / kPaisePerRupee);
    out += '.';
    out += static_cast<char>('0' + paise / 10);
    out += static_cast<char>('0' + paise % 10);
    return out;
}

}  // namespace oms
