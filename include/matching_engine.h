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
// Identifiers (Phase 2): every accepted order gets an exchange order id, and every report an
// exec id, both from engine-wide counters that only increase (so they are unique across
// sessions). Every report carries cum_qty / leaves_qty / order_qty / limit_px.
//
// Cancel / replace (Phase 2), for a resting order only; anything else gets CANCEL_REJECT
// (UnknownOrder if the id was never seen today, TooLateToCancel if it is no longer resting):
//   cancel:  CANCELLED with the leaves.
//   replace: new_qty is the new total quantity, must exceed the filled quantity.
//            Same price, lower quantity: reduced in place, keeps its time priority.
//            Same price and quantity: REPLACED, nothing else changes.
//            Price change or quantity increase: loses priority. It is taken out, REPLACED is
//            reported, then it re-enters like a new order (it can trade) and rests at the back.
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

enum class PassiveFill : std::uint8_t { AtPrice, Through };
PassiveFill parse_passive_fill(const std::string& s);  // "at" | "through", throws otherwise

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

    // Phase 7: when may a participant's resting limit order trade with the next tick's
    // synthetic liquidity? An ASSUMPTION about the unknown queue in front of it.
    //   AtPrice: when the new opposite touch reaches its price (a resting buy at X fills once
    //            the ask is <= X). Optimistic: it assumes no real queue ahead at X. (Phase 1 rule.)
    //   Through: only when the market trades THROUGH its price (ask < X for a buy): whatever
    //            queue was ahead at X must have been used up. Conservative; touching never fills.
    // Orders that take liquidity (market, marketable limit) are not affected.
    PassiveFill passive_fill = PassiveFill::AtPrice;
    // Phase 8, with Through only: on each tick, each synthetic level that reaches a resting
    // participant's price exactly trades with it with this probability (deterministic: a hash of
    // the tick's sequence number and the price). 0 = Through, 100 = AtPrice. A queue-position
    // ASSUMPTION: "some of the time, the queue ahead of us was short enough".
    std::int64_t touch_fill_pct = 0;

    // Phase 8: synthetic market impact, an ASSUMPTION. Participants' net liquidity-taking flow
    // in a tick (buys - sells, against synthetic depth) moves the next tick's synthetic book by
    // impact_bps_per_pct basis points per 1% of that bar's volume; the shift then decays to
    // impact_decay_pct % of itself each tick, and resets at the day's end. Only the simulated
    // book moves: the historical feed the strategies see does not (they meet their impact only in
    // their fills). 0 = off (the Phase 1 book).
    std::int64_t impact_bps_per_pct = 0;
    std::int64_t impact_decay_pct   = 50;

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
    BookId resting_id    = 0;   // book id if it rested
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
    std::uint64_t synthetic_withheld = 0;  // Phase 7, Through: synthetic levels not rested (a participant sat there)
    std::uint64_t touch_fills_allowed = 0; // Phase 8: synthetic levels allowed to trade at a participant's price
    Price         impact_max_paise    = 0; // Phase 8: largest |shift| applied to the synthetic book
    std::uint64_t impact_ticks        = 0; // Phase 8: ticks on which the book was shifted
    std::uint64_t cancels          = 0;  // participant orders/remainders cancelled, any reason
    std::uint64_t expired          = 0;
    std::uint64_t self_trade_cancels = 0;
    std::uint64_t replaces         = 0;
    std::uint64_t cancel_rejects   = 0;  // cancel or replace refused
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

    // Cancels a resting order by the client's id. True: the owner gets CANCELLED (reason
    // UserCancel). False: the owner gets CANCEL_REJECT (UnknownOrder / TooLateToCancel).
    bool cancel_order(SessionId session, OrderId cl_id);

    // Changes a resting limit order (rules above). True: REPLACED (and maybe fills).
    // False: CANCEL_REJECT with ResponseTo::Replace; the order keeps its old terms.
    bool replace_order(SessionId session, OrderId cl_id, Qty new_qty, Price new_px);

    // Phase 3. The exchange's current view of one client order of the trading day: an ExecReport
    // of type STATUS (exec_id = the last one sent for it; reason NotReceived if unknown). Not
    // queued: the caller sends it.
    ExecReport order_status(SessionId session, OrderId cl_id) const;
    // Cancels every resting order of the session, oldest first, reporting each as CANCELLED with
    // `why` into the session's outbox (cancel on disconnect). Returns how many.
    std::size_t cancel_all(SessionId session, ExecReason why);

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
    // What the exchange knows about one client order, for the trading day.
    struct ClientOrder {
        ExchOrderId exch_id = 0;   // 0: rejected, never accepted
        BookId      resting = 0;   // 0: not resting (rejected, filled, cancelled, IOC done)
        Side        side    = Side::Buy;
        OrderType   type    = OrderType::Limit;
        Qty         qty     = 0;   // current total quantity (changes on replace)
        Price       px      = 0;   // current limit
        Qty         cum     = 0;   // filled so far
        ExecId      last_exec = 0; // the last exec id reported for it
    };
    struct ClientKeyHash {
        std::size_t operator()(const ClientKey& k) const noexcept {
            return std::hash<std::uint64_t>{}(k.cl_id * 0x9E37'79B9'7F4A'7C15ull ^ k.session);
        }
    };

    void report(SessionId s, ExecType type, OrderId id, ClientOrder& c, Qty last_qty, Price last_px, Qty leaves,
                ExecReason why, ResponseTo to = ResponseTo::None);
    void cancel_reject(SessionId s, OrderId id, ClientOrder* c, ResponseTo to, ExecReason why);
    ClientOrder* find_client(SessionId s, OrderId id);
    const ClientOrder* find_client(SessionId s, OrderId id) const;
    void on_maker_fill(const BookEvent& e);
    // Matches `qty` of client order `c` as the taker, then rests (DAY limit) or cancels the rest.
    void execute(SessionId session, OrderId id, std::uint32_t ref, TimeInForce tif, Qty qty, ExecutionSummary& sum);
    ExecReason validate_terms(OrderType type, Qty qty, Price px) const;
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
    // Client orders of the trading day: records in clients_ (index = BookOrder::owner_ref, so a
    // maker fill finds its record without hashing), looked up by client id through client_ids_.
    std::vector<ClientOrder> clients_;
    std::pmr::unordered_map<ClientKey, std::uint32_t, ClientKeyHash> client_ids_;
    std::vector<SessionState> sessions_;   // index = SessionId; [0] is the synthetic owner
    std::vector<BookEvent>    events_;     // reused scratch buffers
    std::vector<BookId>  synthetic_ids_;
    std::int64_t         flow_ = 0;       // Phase 8: participants' net taking flow this tick (buy +)
    std::int64_t         impact_mp_ = 0;  // Phase 8: current shift of the synthetic book, milli-paise
    std::vector<BookOrder>    scratch_;

    bool          has_market_ = false;
    bool          has_seq_    = false;
    SeqNum        last_seq_   = 0;
    std::int32_t  date_       = 0;
    TimestampNs   now_        = 0;
    ExchOrderId   next_exch_id_ = 0;
    ExecId        next_exec_id_ = 0;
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
    void cancel_order(OrderId id) override { engine_.cancel_order(session_, id); }
    void replace_order(OrderId id, Qty new_qty, Price new_px) override {
        engine_.replace_order(session_, id, new_qty, new_px);
    }
    void poll_reports(std::vector<ExecReport>& out) override { engine_.poll_reports(session_, out); }
    bool wait_for_reports(int /*timeout_ms*/) override { return false; }  // reports are immediate
    void on_market_tick(const Tick& t) override { engine_.on_tick(t); }
    SessionId session() const { return session_; }

private:
    MatchingEngine& engine_;
    SessionId       session_;
};

}  // namespace oms
