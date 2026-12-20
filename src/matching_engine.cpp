#include "matching_engine.h"

#include "rng.h"

#include "prefault.h"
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

PassiveFill parse_passive_fill(const std::string& s) {
    if (s == "at") return PassiveFill::AtPrice;
    if (s == "through") return PassiveFill::Through;
    throw std::invalid_argument("passive fill rule must be at or through, got '" + s + "'");
}

std::string describe(const BookConfig& c) {
    char buf[320];
    std::snprintf(buf, sizeof buf,
                  "shared limit order book, tick %lld paise; synthetic depth (a model, not market data): "
                  "%d level(s)/side, each max(%lld sh, %.2f%% of bar volume)",
                  static_cast<long long>(c.tick_size), c.depth_levels, static_cast<long long>(c.depth_min_qty),
                  static_cast<double>(c.depth_bps) / 100.0);
    std::string out = buf;
    // Only mentioned when not the Phase 1 default, so earlier outputs stay byte-identical.
    if (c.passive_fill == PassiveFill::Through) out += "; resting orders fill only when traded through";
    if (c.touch_fill_pct > 0) out += " (or at their price " + std::to_string(c.touch_fill_pct) + "% of the time)";
    if (c.impact_bps_per_pct > 0) {
        out += "; synthetic impact " + std::to_string(c.impact_bps_per_pct) + " bps per 1% of bar volume, " +
               std::to_string(c.impact_decay_pct) + "% left per bar";
    }
    return out;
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
    prefault(clients_, config_.capacity);  // reserved and pre-faulted: no page fault on the hot path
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

void MatchingEngine::report(SessionId s, ExecType type, OrderId id, ClientOrder& c, Qty last_qty, Price last_px,
                            Qty leaves, ExecReason why, ResponseTo to) {
    if (!session_open(s)) return;  // synthetic owner, or a session that has gone
    ExecReport r;
    r.type = type;
    r.order_id = id;
    r.last_qty = last_qty;
    r.last_px = last_px;
    r.ts_ns = now_;
    r.leaves_qty = leaves;
    r.reason = why;
    r.exch_order_id = c.exch_id;
    r.exec_id = ++next_exec_id_;
    r.cum_qty = c.cum;
    r.order_qty = c.qty;
    r.limit_px = c.type == OrderType::Limit ? c.px : 0;
    r.response_to = to;
    c.last_exec = r.exec_id;
    sessions_[s].outbox.push_back(r);
}

void MatchingEngine::cancel_reject(SessionId s, OrderId id, ClientOrder* c, ResponseTo to, ExecReason why) {
    ClientOrder none{};
    ClientOrder& co = c ? *c : none;
    report(s, ExecType::CancelReject, id, co, 0, 0, co.resting ? co.qty - co.cum : 0, why, to);
    ++stats_.cancel_rejects;
}

MatchingEngine::ClientOrder* MatchingEngine::find_client(SessionId s, OrderId id) {
    const auto it = client_ids_.find(ClientKey{s, id});
    return it == client_ids_.end() ? nullptr : &clients_[it->second];
}

const MatchingEngine::ClientOrder* MatchingEngine::find_client(SessionId s, OrderId id) const {
    const auto it = client_ids_.find(ClientKey{s, id});
    return it == client_ids_.end() ? nullptr : &clients_[it->second];
}

ExecReport MatchingEngine::order_status(SessionId session, OrderId cl_id) const {
    ExecReport r;
    r.type = ExecType::Status;
    r.order_id = cl_id;
    r.ts_ns = now_;
    const ClientOrder* c = find_client(session, cl_id);
    if (c == nullptr) {
        r.reason = ExecReason::NotReceived;
        return r;
    }
    r.exch_order_id = c->exch_id;
    r.exec_id = c->last_exec;
    r.cum_qty = c->cum;
    r.leaves_qty = c->resting ? c->qty - c->cum : 0;
    r.order_qty = c->qty;
    r.limit_px = c->type == OrderType::Limit ? c->px : 0;
    return r;
}

std::size_t MatchingEngine::cancel_all(SessionId session, ExecReason why) {
    if (!session_open(session)) return 0;
    scratch_.clear();
    book_.for_each_order([&](const BookOrder& o) {
        if (o.session == session) scratch_.push_back(o);
    });
    std::sort(scratch_.begin(), scratch_.end(), [](const BookOrder& a, const BookOrder& b) { return a.seq < b.seq; });
    for (const BookOrder& o : scratch_) {
        book_.cancel(o.id);
        ClientOrder& c = clients_[o.owner_ref];
        c.resting = 0;
        report(session, ExecType::Cancelled, o.cl_id, c, o.leaves, 0, 0, why);
        ++stats_.cancels;
    }
    return scratch_.size();
}

// A participant's resting order traded: update what the exchange knows, then tell its owner.
void MatchingEngine::on_maker_fill(const BookEvent& e) {
    if (e.maker.session == kSyntheticSession) return;
    ClientOrder& c = clients_[e.maker.owner_ref];  // every participant order in the book has its record
    c.cum += e.qty;
    if (e.maker.leaves == 0) c.resting = 0;
    report(e.maker.session, ExecType::Fill, e.maker.cl_id, c, e.qty, e.px, e.maker.leaves, ExecReason::None);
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
        ClientOrder& c = clients_[o.owner_ref];
        c.resting = 0;
        report(o.session, ExecType::Cancelled, o.cl_id, c, o.leaves, 0, 0, ExecReason::Expired);
        ++stats_.expired;
        ++stats_.cancels;
    }
    client_ids_.clear();  // client order ids are unique per session per trading day
    clients_.clear();
    flow_ = 0;            // impact does not carry over to the next day
    impact_mp_ = 0;
}

Qty MatchingEngine::level_qty(std::uint32_t bar_volume) const {
    const Qty from_volume = static_cast<Qty>(bar_volume) * config_.depth_bps / 10'000;
    return std::max(config_.depth_min_qty, from_volume);
}

void MatchingEngine::refresh_synthetic(const Tick& t) {
    for (const BookId id : synthetic_ids_) book_.cancel(id);  // false if it traded away: fine
    synthetic_ids_.clear();
    if (config_.depth_levels <= 0) return;

    const Qty q = level_qty(t.volume);
    // Impact: last tick's net taking flow shifts this tick's synthetic book (decaying).
    Price shift = 0;
    if (config_.impact_bps_per_pct > 0) {
        const std::int64_t vol = std::max<std::int64_t>(t.volume, 1);
        // bps per 1% of volume: shift = bps * (flow * 100 / vol) / 10,000 * price, in milli-paise.
        // 128-bit intermediate: bps (<= 10,000) x flow x price can pass 2^63 with deep synthetic
        // books. The shift is capped at +-50% of the price, so the bid stays above zero.
        __extension__ using Wide = __int128;
        const Wide cap = static_cast<Wide>(std::max<Price>(Price{t.last}, 0)) * 500;
        Wide next = static_cast<Wide>(impact_mp_) * config_.impact_decay_pct / 100 +
                    static_cast<Wide>(config_.impact_bps_per_pct) * flow_ * t.last * 10 / vol;
        if (next > cap) next = cap;
        if (next < -cap) next = -cap;
        impact_mp_ = static_cast<std::int64_t>(next);
        flow_ = 0;
        const std::int64_t tick_mp = config_.tick_size * 1'000;
        const std::int64_t half = impact_mp_ >= 0 ? tick_mp / 2 : -tick_mp / 2;
        shift = (impact_mp_ + half) / tick_mp * config_.tick_size;  // nearest tick
        if (shift != 0) {
            ++stats_.impact_ticks;
            stats_.impact_max_paise = std::max(stats_.impact_max_paise, shift < 0 ? -shift : shift);
        }
    }
    if (q <= 0) return;
    const Price ask = t.ask + shift, bid = t.bid + shift;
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
    // Through: trade only with participants priced strictly better than this level, and if one
    // still rests AT this price, don't rest here either (that would lock the book): the unknown
    // real queue ahead of the participant is assumed to absorb this level.
    bool through = config_.passive_fill == PassiveFill::Through;
    if (through && config_.touch_fill_pct > 0) {  // Phase 8: sometimes the queue ahead was short enough
        const std::uint64_t h = mix64(last_seq_ * 0x9E37'79B9ull ^ static_cast<std::uint64_t>(px) << 1 ^
                                      (side == Side::Buy ? 1u : 0u));
        if (static_cast<std::int64_t>(h % 100) < config_.touch_fill_pct) {
            through = false;
            ++stats_.touch_fills_allowed;
        }
    }
    const Price limit = !through ? px : side == Side::Sell ? px + config_.tick_size : px - config_.tick_size;
    const Qty traded = book_.match(side, limit, qty, kSyntheticSession, events_);
    for (const BookEvent& e : events_) {
        if (e.kind != BookEvent::Kind::Trade) continue;  // no self-trade check for synthetic flow
        on_maker_fill(e);
        ++stats_.trades;
        stats_.participant_qty += e.qty;
        stats_.synthetic_qty += e.qty;
    }
    if (qty - traded <= 0) return;
    if (through) {
        const std::optional<Price> opp = side == Side::Sell ? book_.best_bid() : book_.best_ask();
        if (opp && (side == Side::Sell ? *opp >= px : *opp <= px)) {
            ++stats_.synthetic_withheld;
            return;
        }
    }
    synthetic_ids_.push_back(book_.add(kSyntheticSession, 0, side, px, qty - traded));
}

// ---------------------------------------------------------------- orders

ExecReason MatchingEngine::validate_terms(OrderType type, Qty qty, Price px) const {
    if (qty <= 0 || qty > config_.max_order_qty) return ExecReason::InvalidQty;
    const bool is_limit = type == OrderType::Limit;
    if (is_limit && (px <= 0 || px > config_.max_price || px % config_.tick_size != 0)) return ExecReason::InvalidPrice;
    Price bound = 0;  // worst-case notional must fit, so the fill arithmetic cannot overflow
    if (!checked_mul(is_limit ? px : config_.max_price, qty, bound)) return ExecReason::Overflow;
    return ExecReason::None;
}

void MatchingEngine::execute(SessionId session, OrderId id, std::uint32_t ref, TimeInForce tif, Qty qty,
                             ExecutionSummary& sum) {
    ClientOrder& c = clients_[ref];  // stable here: nothing below adds a client order
    const bool is_limit = c.type == OrderType::Limit;
    const std::optional<Price> limit = is_limit ? std::optional<Price>(c.px) : std::nullopt;
    events_.clear();
    book_.match(c.side, limit, qty, session, events_);
    Qty done = 0;
    for (const BookEvent& e : events_) {
        if (e.kind == BookEvent::Kind::SelfTradeCancel) {
            ClientOrder& m = clients_[e.maker.owner_ref];
            m.resting = 0;
            report(e.maker.session, ExecType::Cancelled, e.maker.cl_id, m, e.qty, 0, 0, ExecReason::SelfTrade);
            ++stats_.self_trade_cancels;
            ++stats_.cancels;
            continue;
        }
        done += e.qty;
        Price trade_notional = 0;
        if (!checked_mul(e.px, e.qty, trade_notional) || !checked_add(sum.notional, trade_notional, sum.notional)) {
            sum.reason = ExecReason::Overflow;  // unreachable within the validated bounds
        }
        on_maker_fill(e);
        c.cum += e.qty;
        report(session, ExecType::Fill, id, c, e.qty, e.px, qty - done, ExecReason::None);
        ++stats_.trades;
        stats_.participant_qty += e.qty;
        if (e.maker.session == kSyntheticSession) {
            stats_.synthetic_qty += e.qty;
            flow_ += c.side == Side::Buy ? e.qty : -e.qty;  // impact model input (taking flow only)
        }
    }
    sum.executed_qty = done;
    if (done > 0) sum.avg_px = rounded_avg_price(sum.notional, done);

    // The rest: a DAY limit rests; anything else is cancelled.
    const Qty rest = qty - done;
    if (rest <= 0) return;
    if (is_limit && tif == TimeInForce::Day) {
        sum.resting_id = book_.add(session, id, c.side, c.px, rest, ref);
        sum.leaves_qty = rest;
        c.resting = sum.resting_id;
    } else {
        report(session, ExecType::Cancelled, id, c, rest, 0, 0, ExecReason::IocRemainder);
        ++stats_.cancels;
        sum.cancelled_qty = rest;
        if (sum.reason == ExecReason::None) sum.reason = ExecReason::IocRemainder;
    }
}

ExecutionSummary MatchingEngine::add_order(SessionId session, const Order& o) {
    ExecutionSummary sum;
    if (!session_open(session)) return sum;  // nobody to answer
    ++stats_.orders;

    ClientOrder terms;
    terms.side = o.side;
    terms.type = o.type;
    terms.qty = o.qty;
    terms.px = o.type == OrderType::Limit ? o.limit_px : 0;
    const auto reject = [&](ExecReason why) {
        report(session, ExecType::Reject, o.id, terms, 0, 0, 0, why);
        ++stats_.rejects;
        sum.reason = why;
        return sum;
    };

    // 1. Validation. The id check comes first so a duplicate never overwrites the index.
    const ClientKey key{session, o.id};
    if (o.id == 0 || client_ids_.count(key) > 0) return reject(ExecReason::DuplicateId);
    const auto ref = static_cast<std::uint32_t>(clients_.size());
    client_ids_.emplace(key, ref);  // the id is used now, even if the order is rejected below
    clients_.push_back(terms);
    ClientOrder& c = clients_.back();

    const ExecReason bad = validate_terms(o.type, o.qty, o.limit_px);
    if (bad != ExecReason::None) return reject(bad);
    if (!has_market_) return reject(ExecReason::NoMarket);

    sum.accepted = true;
    c.exch_id = ++next_exch_id_;
    report(session, ExecType::Ack, o.id, c, 0, 0, o.qty, ExecReason::None);

    // Market orders never rest: DAY means IOC for them.
    const TimeInForce tif = (o.type == OrderType::Market && o.tif == TimeInForce::Day) ? TimeInForce::Ioc : o.tif;

    // 2. FOK: all or nothing, decided before anything trades.
    if (tif == TimeInForce::Fok) {
        const std::optional<Price> limit = o.type == OrderType::Limit ? std::optional<Price>(c.px) : std::nullopt;
        if (book_.fillable(o.side, limit, o.qty, session) < o.qty) {
            report(session, ExecType::Cancelled, o.id, c, o.qty, 0, 0, ExecReason::FokUnfillable);
            ++stats_.cancels;
            sum.reason = ExecReason::FokUnfillable;
            sum.cancelled_qty = o.qty;
            return sum;
        }
    }

    // 3. Match, then rest or cancel the remainder.
    execute(session, o.id, ref, tif, o.qty, sum);
    return sum;
}

bool MatchingEngine::cancel_order(SessionId session, OrderId cl_id) {
    if (!session_open(session)) return false;
    ClientOrder* c = find_client(session, cl_id);
    if (c == nullptr) {
        cancel_reject(session, cl_id, nullptr, ResponseTo::Cancel, ExecReason::UnknownOrder);
        return false;
    }
    BookOrder removed;
    if (c->resting == 0 || !book_.cancel(c->resting, &removed)) {
        c->resting = 0;
        cancel_reject(session, cl_id, c, ResponseTo::Cancel, ExecReason::TooLateToCancel);
        return false;
    }
    c->resting = 0;
    report(session, ExecType::Cancelled, cl_id, *c, removed.leaves, 0, 0, ExecReason::UserCancel);
    ++stats_.cancels;
    return true;
}

bool MatchingEngine::replace_order(SessionId session, OrderId cl_id, Qty new_qty, Price new_px) {
    if (!session_open(session)) return false;
    ClientOrder* c = find_client(session, cl_id);
    if (c == nullptr) {
        cancel_reject(session, cl_id, nullptr, ResponseTo::Replace, ExecReason::UnknownOrder);
        return false;
    }
    const BookOrder* resting = c->resting != 0 ? book_.find(c->resting) : nullptr;
    if (resting == nullptr) {
        c->resting = 0;
        cancel_reject(session, cl_id, c, ResponseTo::Replace, ExecReason::TooLateToCancel);
        return false;
    }
    // new_qty is the total quantity: it must leave something to work, within the exchange's limits.
    ExecReason bad = new_qty <= c->cum ? ExecReason::InvalidReplace : validate_terms(OrderType::Limit, new_qty, new_px);
    if (bad != ExecReason::None) {
        cancel_reject(session, cl_id, c, ResponseTo::Replace, bad);
        return false;
    }
    const Qty old_leaves = resting->leaves;
    const Qty new_leaves = new_qty - c->cum;
    ++stats_.replaces;

    // Same price, no increase: keeps its place in the queue.
    if (new_px == c->px && new_leaves <= old_leaves) {
        if (new_leaves < old_leaves) book_.reduce(c->resting, new_leaves);
        c->qty = new_qty;
        report(session, ExecType::Replaced, cl_id, *c, 0, 0, new_leaves, ExecReason::None);
        return true;
    }
    // Otherwise it loses priority: out of the book, REPLACED, then in again like a new order.
    book_.cancel(c->resting);
    c->resting = 0;
    c->qty = new_qty;
    c->px = new_px;
    report(session, ExecType::Replaced, cl_id, *c, 0, 0, new_leaves, ExecReason::None);
    ExecutionSummary sum;
    execute(session, cl_id, static_cast<std::uint32_t>(c - clients_.data()), TimeInForce::Day, new_leaves, sum);
    return true;
}

}  // namespace oms
