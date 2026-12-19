#pragma once

// The simulated exchange's matching engine: one shared limit order book that every session
// trades against, with price-time priority, partial fills and cancels.
//
// SIMULATION, NOT AN EXCHANGE. The historical data has no order book (only 1-minute bars), so
// the liquidity other participants would provide is MODELLED: on every tick the engine removes
// its previous synthetic orders and places new ones around that tick's bid/ask (see
// BookConfig). This synthetic depth is an assumption made up for the simulation, not
// historical order-book data. Participant orders (from mini_oms sessions) are real orders in
// the simulation: they rest in the same book, keep their time priority across ticks, and can
// trade with each other.
//
// Per tick, in this order:
//   1. ignore the tick if its seq is not newer than the last one, or its prices are invalid
//   2. if the IST date changed: expire every resting DAY order (CANCELLED, reason Expired)
//   3. cancel last tick's synthetic orders still resting
//   4. submit new synthetic sells (asks, from the touch outwards), then synthetic buys
//      (bids). Each is matched like any incoming order first, so a participant's resting
//      limit that the new market has moved through is filled at the participant's own price
//      (the maker's price), then the remainder rests as depth.
//
// Per order (add_order): validate -> ACK -> (FOK pre-check) -> match -> rest (DAY limit) or
// cancel the remainder (market, IOC, FOK). Every step produces ExecReports in the owning
// session's outbox; makers hit by a taker get their FILLs in their own outboxes.
//
// Deterministic: output depends only on the sequence of calls. No clocks, no randomness;
// iteration order is the book's price/time order.
//
// Single-threaded: call everything from one thread.

#include "checked.h"
#include "gateway.h"
#include "order_book.h"
#include "types.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <string>
#include <unordered_map>
#include <vector>

namespace oms {

// Which fill model the exchange uses.
//   Touch: the original model (ExchangeSim): unlimited liquidity at the touch, every order
//          fills in full; one engine per session. Kept as the regression mode: it reproduces
//          the Phase 0 baseline byte for byte.
//   Book:  this engine: a shared limit order book with synthetic depth.
enum class FillModel : std::uint8_t { Touch, Book };
const char* to_string(FillModel m);
FillModel parse_fill_model(const std::string& s);  // "touch" | "book", throws otherwise

struct BookConfig {
    // Exchange rules (simulated)
    Price tick_size     = 5;               // paise; limit prices must be a multiple
    Qty   max_order_qty = 10'000'000;      // larger orders are rejected
    Price max_price     = 1'000'000'000;   // paise (Rs 1 crore); larger limit prices are rejected

    // Synthetic depth model: an ASSUMPTION, not data. Each side gets `depth_levels`
    // levels, one tick apart, starting at the tick's bid/ask; each level holds
    // max(depth_min_qty, bar volume * depth_bps / 10,000) shares.
    int   depth_levels  = 5;               // 0 = no synthetic liquidity at all
    Qty   depth_bps     = 100;             // 100 bps = 1% of the bar's volume per level
    Qty   depth_min_qty = 100;

    // Memory: resting orders preallocated, and the arena behind the price-level maps and
    // the client-id index. Beyond these the engine still works but allocates.
    std::size_t capacity    = 65'536;
    std::size_t arena_bytes = 4u << 20;
};

std::string describe(const BookConfig& c);  // one line, for program output

// What add_order did with one order.
struct ExecutionSummary {
    bool        accepted      = false;
    ExecReason  reason        = ExecReason::None;  // reject reason, or why a remainder was cancelled
    Qty         executed_qty  = 0;
    Price       notional      = 0;   // sum(px * qty) over its fills, paise (overflow-checked)
    Price       avg_px        = 0;   // notional / executed, rounded half up; 0 if nothing executed
    Qty         leaves_qty    = 0;   // left resting in the book (DAY limit only)
    Qty         cancelled_qty = 0;   // remainder cancelled (market / IOC / FOK)
    ExchOrderId resting_id    = 0;   // book id if it rested
};

struct EngineStats {
    std::uint64_t ticks_applied    = 0;
    std::uint64_t ticks_ignored    = 0;  // stale / duplicate seq (normal in-process: one call per pipeline)
    std::uint64_t ticks_bad        = 0;  // invalid prices, never applied
    std::uint64_t orders           = 0;
    std::uint64_t rejects          = 0;
    std::uint64_t trades           = 0;  // trades involving at least one participant
    Qty           participant_qty  = 0;  // shares traded by participants (each trade counted once)
    Qty           synthetic_qty    = 0;  // of those, shares whose counterparty was synthetic depth
    std::uint64_t cancels          = 0;  // participant orders/remainders cancelled, any reason
    std::uint64_t expired          = 0;
    std::uint64_t self_trade_cancels = 0;
};

class MatchingEngine {
public:
    explicit MatchingEngine(BookConfig config = {});
    MatchingEngine(const MatchingEngine&) = delete;
    MatchingEngine& operator=(const MatchingEngine&) = delete;

    // Sessions: ids start at 1 and are never reused. close_session cancels the session's
    // resting orders (no reports: there is nobody left to send them to).
    SessionId open_session();
    void close_session(SessionId id);
    bool session_open(SessionId id) const;

    void on_tick(const Tick& t);
    ExecutionSummary add_order(SessionId session, const Order& order);

    // Cancels a resting order by the client's id. On success the owner gets CANCELLED
    // (reason UserCancel). False, and no report, if it is not resting (unknown, filled, done).
    bool cancel_order(SessionId session, OrderId cl_id);

    // Appends the session's reports produced since the last call, oldest first.
    void poll_reports(SessionId session, std::vector<ExecReport>& out);
    bool has_reports(SessionId session) const;

    const OrderBook& book() const { return book_; }
    const EngineStats& stats() const { return stats_; }
    const BookConfig& config() const { return config_; }
    bool has_market() const { return has_market_; }

private:
    struct SessionState {
        bool                    open = false;
        std::vector<ExecReport> outbox;
    };
    struct ClientKey {
        SessionId session;
        OrderId   cl_id;
        bool operator==(const ClientKey& o) const { return session == o.session && cl_id == o.cl_id; }
    };
    struct ClientKeyHash {
        std::size_t operator()(const ClientKey& k) const noexcept {
            return std::hash<std::uint64_t>{}(k.cl_id * 0x9E37'79B9'7F4A'7C15ull ^ k.session);
        }
    };

    void report(SessionId s, ExecType type, OrderId id, Qty qty, Price px, Qty leaves, ExecReason why);
    void expire_day();
    void refresh_synthetic(const Tick& t);
    void submit_synthetic(Side side, Price px, Qty qty);
    Qty level_qty(std::uint32_t bar_volume) const;

    BookConfig config_;

    // Memory: map nodes and index nodes come from pool_, which recycles freed blocks and
    // gets new ones from arena_, which carves them out of arena_buf_ (one allocation, at
    // construction). Declared before every container that uses them.
    std::unique_ptr<std::byte[]>        arena_buf_;
    std::pmr::monotonic_buffer_resource arena_;
    std::pmr::unsynchronized_pool_resource pool_;

    OrderBook book_;
    std::pmr::unordered_map<ClientKey, ExchOrderId, ClientKeyHash> client_ids_;  // per trading day
    std::vector<SessionState> sessions_;   // index = SessionId; [0] is the synthetic owner
    std::vector<BookEvent>    events_;     // reused scratch buffers
    std::vector<ExchOrderId>  synthetic_ids_;
    std::vector<BookOrder>    scratch_;

    bool          has_market_ = false;
    bool          has_seq_    = false;
    SeqNum        last_seq_   = 0;
    std::int32_t  date_       = 0;
    TimestampNs   now_        = 0;
    EngineStats   stats_;
};

// In-process OrderGateway onto a shared MatchingEngine: one session per gateway, opened in
// the constructor and closed (resting orders cancelled) in the destructor. The engine must
// outlive the gateway. on_market_tick may be called by several gateways for the same tick:
// the engine applies each seq once.
class BookGateway final : public OrderGateway {
public:
    explicit BookGateway(MatchingEngine& engine) : engine_(engine), session_(engine.open_session()) {}
    ~BookGateway() override { engine_.close_session(session_); }
    BookGateway(const BookGateway&) = delete;
    BookGateway& operator=(const BookGateway&) = delete;

    void send_order(const Order& order) override { engine_.add_order(session_, order); }
    void poll_reports(std::vector<ExecReport>& out) override { engine_.poll_reports(session_, out); }
    bool wait_for_reports(int /*timeout_ms*/) override { return false; }  // reports are immediate
    void on_market_tick(const Tick& t) override { engine_.on_tick(t); }
    SessionId session() const { return session_; }

private:
    MatchingEngine& engine_;
    SessionId       session_;
};

}  // namespace oms
