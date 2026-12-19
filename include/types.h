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
using OrderId     = std::uint64_t;   // client order id (FIX ClOrdID analogue), assigned by the OMS
using ExchOrderId = std::uint64_t;   // exchange order id (FIX OrderID analogue), assigned by the exchange
using ExecId      = std::uint64_t;   // execution id (FIX ExecID analogue): one per exchange event, increasing
using SeqNum      = std::uint64_t;
using TimestampNs = std::int64_t;   // nanoseconds since Unix epoch, UTC

constexpr Price kPaisePerRupee = 100;

enum class Side : std::uint8_t { Buy, Sell };
enum class OrderType : std::uint8_t { Market, Limit };
// The OMS's view of an order (docs/architecture.md §5 has the diagram). Pending* states
// mean "a request is on its way and the exchange has not answered yet".
//   PendingNew      sent, no ACK yet
//   Working         ACKed, nothing filled
//   PartiallyFilled some filled, the rest working
//   Filled          done: everything filled
//   PendingCancel   cancel requested; still working until the exchange confirms
//   Cancelled       done: the rest will never fill
//   PendingReplace  replace requested; old terms still apply until the exchange confirms
//   Rejected        done: the exchange refused the order
//   Uncertain       the OMS cannot know the exchange's state (connection lost with a request
//                   unanswered, or a report inconsistent with what the OMS knows); risk keeps
//                   the worst case reserved until a report resolves it
enum class OrderStatus : std::uint8_t {
    PendingNew, Working, PartiallyFilled, Filled, PendingCancel, Cancelled, PendingReplace, Rejected, Uncertain
};
// Exchange events. Wire values are appended only. CancelReject travels as its own message
// (CancelRejectMsg, like FIX's OrderCancelReject) but is decoded into an ExecReport.
// Status (Phase 3): the exchange's current view of one order, answering an order-status request
// during reconciliation. Not an event: it carries the order's last exec id and is never replayed.
enum class ExecType : std::uint8_t { Ack, Fill, Reject, Cancelled, Replaced, CancelReject, Status };
// Which request a CancelReject answers (FIX CxlRejResponseTo analogue).
enum class ResponseTo : std::uint8_t { None, Cancel, Replace };

// How long an order may wait for a fill (simulator policies, see matching_engine.h):
//   Day: a limit order rests until filled, cancelled, or the trading day ends.
//   Ioc: immediate or cancel - fill what is possible now, cancel the rest.
//   Fok: fill or kill - fill the whole quantity now, or nothing at all.
// Market orders never rest: Day is treated as Ioc.
enum class TimeInForce : std::uint8_t { Day, Ioc, Fok };

// Why an order was rejected or cancelled (ExecReport::reason). Appended only.
enum class ExecReason : std::uint8_t {
    None,
    InvalidQty,       // reject: qty <= 0 or above the exchange maximum
    InvalidPrice,     // reject: limit price <= 0, off the tick grid, or above the maximum
    DuplicateId,      // reject: client order id already used in this session (or 0)
    NoMarket,         // reject: no valid market data yet
    Overflow,         // reject: price * qty does not fit in 64 bits
    IocRemainder,     // cancelled: the unfilled part of an IOC or market order
    FokUnfillable,    // cancelled: FOK order that could not fill in full
    UserCancel,       // cancelled: on request
    Expired,          // cancelled: DAY order at the end of the trading day
    SessionClosed,    // cancelled: the owning session disconnected
    SelfTrade,        // cancelled: resting order that would have traded with its own session
    TooLateToCancel,  // cancel/replace reject: the order is already filled or done
    UnknownOrder,     // cancel/replace reject: the exchange never saw this client order id
    InvalidReplace,   // replace reject: new qty <= filled, a market order, or bad terms
    NotReceived,      // status: the exchange has no record of this client order id (it never arrived)
    Count_            // number of values, keep last
};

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
    TimeInForce tif    = TimeInForce::Day;
};

// ---------------------------------------------------------------------------
// Execution -> Exchange, and the OMS's record of each order
// ---------------------------------------------------------------------------
struct Order {
    OrderId     id            = 0;     // client order id
    Side        side          = Side::Buy;
    OrderType   type          = OrderType::Market;
    Qty         qty           = 0;     // order quantity (current terms; FIX OrderQty)
    Price       limit_px      = 0;     // current terms
    Qty         cum_qty       = 0;     // filled so far (FIX CumQty)
    Price       cum_notional  = 0;     // exact sum(px * qty) over the fills, paise
    OrderStatus status        = OrderStatus::PendingNew;
    TimestampNs created_ns    = 0;
    TimeInForce tif           = TimeInForce::Day;
    ExchOrderId exch_order_id = 0;     // from the first report that carries it
    ExecId      last_exec_id  = 0;     // newest exchange event applied (duplicate detection)
    Qty         pending_qty   = 0;     // PendingReplace: requested terms
    Price       pending_px    = 0;
    Qty         reserved      = 0;     // what this order holds in the OMS's open quantity (risk)

    Qty leaves() const { return qty - cum_qty; }   // FIX LeavesQty while the order lives
    Qty remaining() const { return leaves(); }
    bool is_terminal() const {
        return status == OrderStatus::Filled || status == OrderStatus::Cancelled || status == OrderStatus::Rejected;
    }
    bool is_open() const { return !is_terminal(); }
};

// Average price of `qty` shares that cost `notional` paise in total, rounded to the nearest
// paisa with halves rounded up (away from zero for the positive values used here). The
// notional itself is kept exact; only this derived value is rounded.
inline Price rounded_avg_price(Price notional, Qty qty) { return qty > 0 ? (notional + qty / 2) / qty : 0; }

// ---------------------------------------------------------------------------
// Exchange -> OMS: what happened to an order
// ---------------------------------------------------------------------------
struct ExecReport {
    ExecType    type     = ExecType::Ack;
    OrderId     order_id = 0;   // client order id
    Qty         last_qty = 0;   // Fill: shares in this fill. Cancelled: shares cancelled
    Price       last_px  = 0;   // Fill only: price of this fill
    TimestampNs ts_ns    = 0;
    Qty         leaves_qty = 0;               // shares still open after this event (0 when done)
    ExecReason  reason     = ExecReason::None; // Reject / Cancelled / CancelReject: why
    // Protocol v3 (Phase 2). 0 = not provided.
    ExchOrderId exch_order_id = 0;
    ExecId      exec_id       = 0;   // unique per exchange event, increasing over time
    Qty         cum_qty       = 0;   // filled so far, after this event
    Qty         order_qty     = 0;   // the order's quantity after this event (current terms)
    Price       limit_px      = 0;   // the order's limit after this event
    ResponseTo  response_to   = ResponseTo::None;  // CancelReject only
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
    // Reserved = worst case still to fill: the leaves of every live order, including
    // pending cancels (not released until confirmed), the larger of old and new terms for
    // pending replaces, and uncertain orders. Risk and the strategies use these.
    Qty   open_buy_qty   = 0;
    Qty   open_sell_qty  = 0;
    Qty   filled_buy_qty  = 0;  // bought / sold so far
    Qty   filled_sell_qty = 0;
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
        case OrderStatus::PendingNew:      return "PENDING_NEW";
        case OrderStatus::Working:         return "WORKING";
        case OrderStatus::PartiallyFilled: return "PARTIALLY_FILLED";
        case OrderStatus::Filled:          return "FILLED";
        case OrderStatus::PendingCancel:   return "PENDING_CANCEL";
        case OrderStatus::Cancelled:       return "CANCELLED";
        case OrderStatus::PendingReplace:  return "PENDING_REPLACE";
        case OrderStatus::Rejected:        return "REJECTED";
        case OrderStatus::Uncertain:       return "UNCERTAIN";
    }
    return "UNKNOWN";
}

inline const char* to_string(ExecType t) {
    switch (t) {
        case ExecType::Ack:    return "ACK";
        case ExecType::Fill:   return "FILL";
        case ExecType::Reject: return "REJECT";
        case ExecType::Cancelled: return "CANCELLED";
        case ExecType::Replaced: return "REPLACED";
        case ExecType::CancelReject: return "CANCEL_REJECT";
        case ExecType::Status: return "STATUS";
    }
    return "UNKNOWN";
}

inline const char* to_string(TimeInForce t) {
    switch (t) {
        case TimeInForce::Day: return "DAY";
        case TimeInForce::Ioc: return "IOC";
        case TimeInForce::Fok: return "FOK";
    }
    return "UNKNOWN";
}

inline const char* to_string(ExecReason r) {
    switch (r) {
        case ExecReason::None:          return "none";
        case ExecReason::InvalidQty:    return "invalid_qty";
        case ExecReason::InvalidPrice:  return "invalid_price";
        case ExecReason::DuplicateId:   return "duplicate_id";
        case ExecReason::NoMarket:      return "no_market";
        case ExecReason::Overflow:      return "overflow";
        case ExecReason::IocRemainder:  return "ioc_remainder";
        case ExecReason::FokUnfillable: return "fok_unfillable";
        case ExecReason::UserCancel:    return "user_cancel";
        case ExecReason::Expired:       return "expired";
        case ExecReason::SessionClosed: return "session_closed";
        case ExecReason::SelfTrade:     return "self_trade";
        case ExecReason::TooLateToCancel: return "too_late_to_cancel";
        case ExecReason::UnknownOrder:  return "unknown_order";
        case ExecReason::InvalidReplace: return "invalid_replace";
        case ExecReason::NotReceived:   return "not_received";
        case ExecReason::Count_:        break;
    }
    return "unknown";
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
