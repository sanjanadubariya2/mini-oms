#include "matching_engine.h"

#include "time_util.h"

#include <algorithm>
#include <cstdio>
#include <stdexcept>

namespace oms {

const char* to_string(FillModel m) { return m == FillModel::Touch ? "touch" : "book"; }

FillModel parse_fill_model(const std::string& s) {
    if (s == "touch") return FillModel::Touch;
    if (s == "book") return FillModel::Book;
    throw std::invalid_argument("fill model must be touch or book, got '" + s + "'");
}

std::string describe(const BookConfig& c) {
    char buf[256];
    std::snprintf(buf, sizeof buf,
                  "shared limit order book, tick %lld paise; synthetic depth (a model, not market data): "
                  "%d level(s)/side, each max(%lld sh, %.2f%% of bar volume)",
                  static_cast<long long>(c.tick_size), c.depth_levels, static_cast<long long>(c.depth_min_qty),
                  static_cast<double>(c.depth_bps) / 100.0);
    return buf;
}

MatchingEngine::MatchingEngine(BookConfig config)
    : config_(config),
      arena_buf_(std::make_unique<std::byte[]>(config.arena_bytes)),
      arena_(arena_buf_.get(), config.arena_bytes),
      pool_(&arena_),
      book_(config.capacity, &pool_),
      client_ids_(config.capacity, ClientKeyHash{}, std::equal_to<ClientKey>{}, &pool_) {
    Price product = 0;
    if (config_.tick_size <= 0 || config_.max_order_qty <= 0 || config_.max_price <= 0 || config_.depth_levels < 0 ||
        config_.depth_bps < 0 || config_.depth_min_qty < 0) {
        throw std::invalid_argument("invalid book configuration");
    }
    if (!checked_mul(config_.max_price, config_.max_order_qty, product)) {
        throw std::invalid_argument("max_price * max_order_qty must fit in 64 bits");
    }
    sessions_.reserve(64);
    sessions_.emplace_back();  // [0]: the synthetic liquidity owner, never "open"
    events_.reserve(1'024);
    synthetic_ids_.reserve(static_cast<std::size_t>(2 * config_.depth_levels) + 2);
    scratch_.reserve(1'024);
}

// ---------------------------------------------------------------- sessions

SessionId MatchingEngine::open_session() {
    SessionState s;
    s.open = true;
    s.outbox.reserve(256);
    sessions_.push_back(std::move(s));
    return static_cast<SessionId>(sessions_.size() - 1);
}

bool MatchingEngine::session_open(SessionId id) const { return id < sessions_.size() && sessions_[id].open; }

void MatchingEngine::close_session(SessionId id) {
    if (!session_open(id)) return;
    scratch_.clear();
    book_.for_each_order([&](const BookOrder& o) {
        if (o.session == id) scratch_.push_back(o);
    });
    for (const BookOrder& o : scratch_) {
        book_.cancel(o.id);
        ++stats_.cancels;
    }
    sessions_[id].open = false;
    sessions_[id].outbox.clear();
}

void MatchingEngine::poll_reports(SessionId id, std::vector<ExecReport>& out) {
    if (id >= sessions_.size()) return;
    std::vector<ExecReport>& box = sessions_[id].outbox;
    out.insert(out.end(), box.begin(), box.end());
    box.clear();
}

bool MatchingEngine::has_reports(SessionId id) const { return id < sessions_.size() && !sessions_[id].outbox.empty(); }

void MatchingEngine::report(SessionId s, ExecType type, OrderId id, Qty qty, Price px, Qty leaves, ExecReason why) {
    if (!session_open(s)) return;  // synthetic owner, or a session that has gone
    ExecReport r;
    r.type = type;
    r.order_id = id;
    r.last_qty = qty;
    r.last_px = px;
    r.ts_ns = now_;
    r.leaves_qty = leaves;
    r.reason = why;
    sessions_[s].outbox.push_back(r);
}

// ---------------------------------------------------------------- market data

void MatchingEngine::on_tick(const Tick& t) {
    const SeqNum seq = t.seq;
    if (has_seq_ && seq <= last_seq_) {  // already applied (another gateway, or a stale/duplicate tick)
        ++stats_.ticks_ignored;
        return;
    }
    const Price bid = t.bid, ask = t.ask, last = t.last;
    if (bid <= 0 || ask < bid || last <= 0) {  // never trade on a bad price
        ++stats_.ticks_bad;
        return;
    }
    has_seq_ = true;
    last_seq_ = seq;
    now_ = t.ts_ns;
    const std::int32_t date = ist_date(t.ts_ns);
    if (has_market_ && date != date_) expire_day();
    date_ = date;
    has_market_ = true;
    ++stats_.ticks_applied;
    refresh_synthetic(t);
}

void MatchingEngine::expire_day() {
    scratch_.clear();
    book_.for_each_order([&](const BookOrder& o) {
        if (o.session != kSyntheticSession) scratch_.push_back(o);
    });
    // Oldest first, so the reports come out in a stable order.
    std::sort(scratch_.begin(), scratch_.end(), [](const BookOrder& a, const BookOrder& b) { return a.seq < b.seq; });
    for (const BookOrder& o : scratch_) {
        book_.cancel(o.id);
        report(o.session, ExecType::Cancelled, o.cl_id, o.leaves, 0, 0, ExecReason::Expired);
        ++stats_.expired;
        ++stats_.cancels;
    }
    client_ids_.clear();  // client order ids are unique per session per trading day
}

Qty MatchingEngine::level_qty(std::uint32_t bar_volume) const {
    const Qty from_volume = static_cast<Qty>(bar_volume) * config_.depth_bps / 10'000;
    return std::max(config_.depth_min_qty, from_volume);
}

void MatchingEngine::refresh_synthetic(const Tick& t) {
    for (const ExchOrderId id : synthetic_ids_) book_.cancel(id);  // false if it traded away: fine
    synthetic_ids_.clear();
    if (config_.depth_levels <= 0) return;

    const Qty q = level_qty(t.volume);
    if (q <= 0) return;
    const Price ask = t.ask, bid = t.bid;
    for (int i = 0; i < config_.depth_levels; ++i) submit_synthetic(Side::Sell, ask + i * config_.tick_size, q);
    for (int i = 0; i < config_.depth_levels; ++i) {
        const Price px = bid - i * config_.tick_size;
        if (px <= 0) break;
        submit_synthetic(Side::Buy, px, q);
    }
}

// Synthetic liquidity enters like any incoming order: first it trades with participant
// orders it crosses (at their price), then the rest rests as depth.
void MatchingEngine::submit_synthetic(Side side, Price px, Qty qty) {
    events_.clear();
    const Qty traded = book_.match(side, px, qty, kSyntheticSession, events_);
    for (const BookEvent& e : events_) {
        if (e.kind != BookEvent::Kind::Trade) continue;  // no self-trade check for synthetic flow
        report(e.maker.session, ExecType::Fill, e.maker.cl_id, e.qty, e.px, e.maker.leaves, ExecReason::None);
        ++stats_.trades;
        stats_.participant_qty += e.qty;
        stats_.synthetic_qty += e.qty;
    }
    if (qty - traded > 0) synthetic_ids_.push_back(book_.add(kSyntheticSession, 0, side, px, qty - traded));
}

// ---------------------------------------------------------------- orders

ExecutionSummary MatchingEngine::add_order(SessionId session, const Order& o) {
    ExecutionSummary sum;
    if (!session_open(session)) return sum;  // nobody to answer
    ++stats_.orders;

    const auto reject = [&](ExecReason why) {
        report(session, ExecType::Reject, o.id, 0, 0, 0, why);
        ++stats_.rejects;
        sum.reason = why;
        return sum;
    };

    // 1. Validation. The id check comes first so a duplicate never overwrites the index.
    const ClientKey key{session, o.id};
    if (o.id == 0 || client_ids_.count(key) > 0) return reject(ExecReason::DuplicateId);
    client_ids_.emplace(key, 0);  // the id is used now, even if the order is rejected below

    if (o.qty <= 0 || o.qty > config_.max_order_qty) return reject(ExecReason::InvalidQty);
    const bool is_limit = o.type == OrderType::Limit;
    if (is_limit && (o.limit_px <= 0 || o.limit_px > config_.max_price || o.limit_px % config_.tick_size != 0)) {
        return reject(ExecReason::InvalidPrice);
    }
    Price bound = 0;  // worst-case notional must fit, so the fill arithmetic below cannot overflow
    if (!checked_mul(is_limit ? o.limit_px : config_.max_price, o.qty, bound)) return reject(ExecReason::Overflow);
    if (!has_market_) return reject(ExecReason::NoMarket);

    sum.accepted = true;
    report(session, ExecType::Ack, o.id, 0, 0, o.qty, ExecReason::None);

    // Market orders never rest: DAY means IOC for them.
    const TimeInForce tif = (!is_limit && o.tif == TimeInForce::Day) ? TimeInForce::Ioc : o.tif;
    const std::optional<Price> limit = is_limit ? std::optional<Price>(o.limit_px) : std::nullopt;

    // 2. FOK: all or nothing, decided before anything trades.
    if (tif == TimeInForce::Fok && book_.fillable(o.side, limit, o.qty, session) < o.qty) {
        report(session, ExecType::Cancelled, o.id, o.qty, 0, 0, ExecReason::FokUnfillable);
        ++stats_.cancels;
        sum.reason = ExecReason::FokUnfillable;
        sum.cancelled_qty = o.qty;
        return sum;
    }

    // 3. Match.
    events_.clear();
    book_.match(o.side, limit, o.qty, session, events_);
    Qty done = 0;
    for (const BookEvent& e : events_) {
        if (e.kind == BookEvent::Kind::SelfTradeCancel) {
            report(e.maker.session, ExecType::Cancelled, e.maker.cl_id, e.qty, 0, 0, ExecReason::SelfTrade);
            ++stats_.self_trade_cancels;
            ++stats_.cancels;
            continue;
        }
        done += e.qty;
        Price trade_notional = 0;
        if (!checked_mul(e.px, e.qty, trade_notional) || !checked_add(sum.notional, trade_notional, sum.notional)) {
            sum.reason = ExecReason::Overflow;  // unreachable within the validated bounds
        }
        report(e.maker.session, ExecType::Fill, e.maker.cl_id, e.qty, e.px, e.maker.leaves, ExecReason::None);
        report(session, ExecType::Fill, o.id, e.qty, e.px, o.qty - done, ExecReason::None);
        ++stats_.trades;
        stats_.participant_qty += e.qty;
        if (e.maker.session == kSyntheticSession) stats_.synthetic_qty += e.qty;
    }
    sum.executed_qty = done;
    if (done > 0) sum.avg_px = (sum.notional + done / 2) / done;

    // 4. The rest: a DAY limit rests; anything else is cancelled.
    const Qty rest = o.qty - done;
    if (rest > 0) {
        if (is_limit && tif == TimeInForce::Day) {
            sum.resting_id = book_.add(session, o.id, o.side, o.limit_px, rest);
            sum.leaves_qty = rest;
            client_ids_[key] = sum.resting_id;
        } else {
            report(session, ExecType::Cancelled, o.id, rest, 0, 0, ExecReason::IocRemainder);
            ++stats_.cancels;
            sum.cancelled_qty = rest;
            if (sum.reason == ExecReason::None) sum.reason = ExecReason::IocRemainder;
        }
    }
    return sum;
}

bool MatchingEngine::cancel_order(SessionId session, OrderId cl_id) {
    if (!session_open(session)) return false;
    const auto it = client_ids_.find(ClientKey{session, cl_id});
    if (it == client_ids_.end() || it->second == 0) return false;
    BookOrder removed;
    if (!book_.cancel(it->second, &removed)) return false;  // already filled: the id is stale
    it->second = 0;
    report(session, ExecType::Cancelled, cl_id, removed.leaves, 0, 0, ExecReason::UserCancel);
    ++stats_.cancels;
    return true;
}

}  // namespace oms
