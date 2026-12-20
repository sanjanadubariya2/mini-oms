#include "account_risk.h"

#include "checked.h"

#include <cstdio>
#include <stdexcept>

namespace oms {

const char* to_string(AccountResult r) {
    switch (r) {
        case AccountResult::Pass:           return "pass";
        case AccountResult::UnknownPair:    return "unknown_pair";
        case AccountResult::KillSwitch:     return "account_kill_switch";
        case AccountResult::LossLimit:      return "account_loss_limit";
        case AccountResult::GrossExposure:  return "account_gross";
        case AccountResult::LongExposure:   return "account_long";
        case AccountResult::ShortExposure:  return "account_short";
        case AccountResult::OpenOrderLimit: return "account_open_orders";
        case AccountResult::RateLimit:      return "account_rate";
        case AccountResult::Overflow:       return "account_overflow";
        case AccountResult::SymbolRefused:  return "symbol_refused";
        case AccountResult::Count_:         break;
    }
    return "unknown";
}

void AccountLimits::validate() const {
    if (max_gross_notional <= 0 || max_long_notional <= 0 || max_short_notional <= 0 || max_open_orders <= 0 ||
        max_orders_per_window <= 0 || rate_window_ns <= 0 || max_loss <= 0) {
        throw std::invalid_argument("account limits must all be positive (kNoLimit = off)");
    }
}

AccountRisk::AccountRisk(const InstrumentMaster& master, RiskLimits symbol_limits, std::size_t log_capacity,
                         std::size_t pair_log_capacity)
    : master_(master), symbol_limits_(symbol_limits), pair_log_capacity_(pair_log_capacity),
      log_(log_capacity == 0 ? 1 : log_capacity) {
    symbol_limits_.validate();
}

ClientId AccountRisk::add_account(std::string name, AccountLimits limits) {
    limits.validate();
    Account a;
    a.name = std::move(name);
    a.limits = limits;
    if (limits.max_orders_per_window != kNoLimit) {
        a.rate_ring.assign(static_cast<std::size_t>(limits.max_orders_per_window), 0);
    }
    accounts_.push_back(std::move(a));
    return static_cast<ClientId>(accounts_.size());
}

PairId AccountRisk::find_pair(ClientId client, InstrumentId instrument) const {
    const auto it = pair_index_.find((static_cast<std::uint64_t>(client) << 32) | instrument);
    return it == pair_index_.end() ? kNoPair : it->second;
}

PairId AccountRisk::pair(ClientId client, InstrumentId instrument) {
    if (client < 1 || client > accounts_.size() || !master_.valid(instrument)) return kNoPair;
    const PairId existing = find_pair(client, instrument);
    if (existing != kNoPair) return existing;
    Pair p;
    p.client = client;
    p.instrument = instrument;
    p.engine = std::make_unique<RiskEngine>(symbol_limits_, pair_log_capacity_);
    pairs_.push_back(std::move(p));
    const PairId id = static_cast<PairId>(pairs_.size());
    pair_index_.emplace((static_cast<std::uint64_t>(client) << 32) | instrument, id);
    accounts_[client - 1].pairs.push_back(id);
    return id;
}

ParentId AccountRisk::register_parent(PairId p, Side side, Qty qty, TimestampNs now, RiskResult* why) {
    if (p < 1 || p > pairs_.size()) {
        if (why) *why = RiskResult::ParentUnknown;
        return kInvalidParent;
    }
    return pairs_[p - 1].engine->register_parent(side, qty, now, why);
}

// A pair's contribution at `mark`. Worst case: working buys add to the long side and working
// sells to the short side, even where they would offset a position (as the pair engine does).
bool AccountRisk::value_pair(const RiskExposure& e, Price mark, AccountExposure& out) {
    Price pos_value = 0;
    if (!checked_mul(e.position, mark, pos_value)) return false;
    const Price long_pos = e.position > 0 ? pos_value : 0;
    const Price short_pos = e.position < 0 ? -pos_value : 0;
    AccountExposure x;
    if (!checked_add(long_pos, e.reserved_buy_notional, x.long_notional) ||
        !checked_add(short_pos, e.reserved_sell_notional, x.short_notional) ||
        !checked_add(x.long_notional, x.short_notional, x.gross_notional) ||
        !checked_add(e.sell_notional, -e.buy_notional, x.pnl) || !checked_add(x.pnl, pos_value, x.pnl)) {
        return false;
    }
    x.open_orders = e.open_orders;
    out = x;
    return true;
}

bool AccountRisk::refresh(Pair& p, Account& a, Price mark) {
    AccountExposure nx;
    if (!value_pair(p.engine->exposure(), mark, nx)) return false;
    AccountExposure t = a.x;
    if (!checked_add(t.gross_notional, nx.gross_notional - p.x.gross_notional, t.gross_notional) ||
        !checked_add(t.long_notional, nx.long_notional - p.x.long_notional, t.long_notional) ||
        !checked_add(t.short_notional, nx.short_notional - p.x.short_notional, t.short_notional) ||
        !checked_add(t.pnl, nx.pnl - p.x.pnl, t.pnl)) {
        return false;
    }
    t.open_orders += nx.open_orders - p.x.open_orders;
    a.x = t;
    p.x = nx;
    p.mark = mark;
    return true;
}

AccountResult AccountRisk::record(AccountResult r, RiskResult sym, const Pair& p, const OrderIntent& what, Price px,
                                  std::int64_t value, std::int64_t limit, ReservationId id, TimestampNs now) {
    AccountDecisionRecord rec;
    rec.seq = ++seq_;
    rec.now = now;
    rec.value = value;
    rec.limit = limit;
    rec.qty = what.qty;
    rec.px = px;
    rec.client = p.client;
    rec.instrument = p.instrument;
    rec.reservation = id;
    rec.result = r;
    rec.symbol = sym;
    rec.side = what.side;
    log_[static_cast<std::size_t>((rec.seq - 1) % log_.size())] = rec;
    ++counts_[static_cast<std::size_t>(r)];
    ++symbol_counts_[static_cast<std::size_t>(sym)];
    return r;
}

AccountDecision AccountRisk::check_and_reserve(PairId pid, ParentId parent, const OrderIntent& intent,
                                               const MarketState& m, bool md_stale, TimestampNs now) {
    AccountDecision d;
    if (pid < 1 || pid > pairs_.size()) {
        d.result = AccountResult::UnknownPair;
        ++counts_[static_cast<std::size_t>(d.result)];
        return d;
    }
    Pair& p = pairs_[pid - 1];
    Account& a = accounts_[p.client - 1];
    const AccountLimits& L = a.limits;

    // 1. Kill switch, then the loss limit with this pair re-marked to the current trade price.
    if (a.killed) {
        d.result = record(AccountResult::KillSwitch, RiskResult::Pass, p, intent, 0, 0, 0, 0, now);
        return d;
    }
    if (m.last > 0 && !refresh(p, a, m.last)) {
        d.result = record(AccountResult::Overflow, RiskResult::Pass, p, intent, 0, 0, 0, 0, now);
        return d;
    }
    if (L.max_loss != kNoLimit && a.x.pnl <= -L.max_loss) {
        a.killed = true;
        d.result = record(AccountResult::LossLimit, RiskResult::Pass, p, intent, 0, a.x.pnl, -L.max_loss, 0, now);
        return d;
    }

    // 2. Value the order exactly as the pair engine will reserve it.
    const Price touch = intent.side == Side::Buy ? m.ask : m.bid;
    const Price px = RiskEngine::reservation_px(intent.side, intent.type, intent.limit_px, 0, touch);
    Price notional = 0;
    if (intent.qty > 0 && px > 0 && !checked_mul(intent.qty, px, notional)) {
        d.result = record(AccountResult::Overflow, RiskResult::Pass, p, intent, px, 0, 0, 0, now);
        return d;
    }
    // An order the pair engine will refuse anyway (bad quantity, no market) adds nothing here.
    if (intent.qty <= 0 || px <= 0) notional = 0;

    // 3. Account exposure after this order.
    Price after = 0;
    if (!checked_add(a.x.gross_notional, notional, after)) {
        d.result = record(AccountResult::Overflow, RiskResult::Pass, p, intent, px, 0, 0, 0, now);
        return d;
    }
    if (after > L.max_gross_notional) {
        d.result = record(AccountResult::GrossExposure, RiskResult::Pass, p, intent, px, after, L.max_gross_notional, 0, now);
        return d;
    }
    const bool buy = intent.side == Side::Buy;
    const Price side_now = buy ? a.x.long_notional : a.x.short_notional;
    const Price side_limit = buy ? L.max_long_notional : L.max_short_notional;
    Price side_after = 0;
    if (!checked_add(side_now, notional, side_after)) {
        d.result = record(AccountResult::Overflow, RiskResult::Pass, p, intent, px, 0, 0, 0, now);
        return d;
    }
    if (side_after > side_limit) {
        d.result = record(buy ? AccountResult::LongExposure : AccountResult::ShortExposure, RiskResult::Pass, p, intent,
                          px, side_after, side_limit, 0, now);
        return d;
    }
    if (a.x.open_orders + 1 > L.max_open_orders) {
        d.result = record(AccountResult::OpenOrderLimit, RiskResult::Pass, p, intent, px, a.x.open_orders + 1,
                          L.max_open_orders, 0, now);
        return d;
    }
    if (!a.rate_ring.empty() && a.rate_count >= a.rate_ring.size()) {
        // The oldest of the last max_orders_per_window approvals must be outside the window.
        const TimestampNs oldest = a.rate_ring[a.rate_next];
        if (now - oldest < L.rate_window_ns) {
            d.result = record(AccountResult::RateLimit, RiskResult::Pass, p, intent, px,
                              static_cast<std::int64_t>(a.rate_ring.size()) + 1, L.max_orders_per_window, 0, now);
            return d;
        }
    }

    // 4. The pair engine: every per-instrument check, and the reservation.
    const RiskDecision rd = p.engine->check_and_reserve(intent, parent, m, md_stale, now);
    if (rd.result != RiskResult::Pass) {
        d.result = record(AccountResult::SymbolRefused, rd.result, p, intent, px, 0, 0, 0, now);
        d.symbol = rd.result;
        return d;
    }

    // 5. The account takes the reservation. Same mark as step 1, so the gross grows by exactly
    // `notional` and stays within the limit checked in step 3.
    refresh(p, a, p.mark);
    if (!a.rate_ring.empty()) {
        a.rate_ring[a.rate_next] = now;
        a.rate_next = (a.rate_next + 1) % a.rate_ring.size();
        ++a.rate_count;
    }
    a.peak_gross = std::max(a.peak_gross, a.x.gross_notional);
    a.peak_open = std::max(a.peak_open, a.x.open_orders);
    d.id = rd.id;
    d.result = record(AccountResult::Pass, RiskResult::Pass, p, intent, px, 0, 0, rd.id, now);
    return d;
}

void AccountRisk::sync(PairId pid, ReservationId id, const Order& o) {
    if (pid < 1 || pid > pairs_.size()) return;
    Pair& p = pairs_[pid - 1];
    p.engine->sync(id, o);
    refresh(p, accounts_[p.client - 1], p.mark);  // fills and releases at the pair's mark
}

void AccountRisk::trip_kill_switch(ClientId c, TimestampNs /*now*/) { accounts_.at(c - 1).killed = true; }

bool AccountRisk::reset_kill_switch(ClientId c, const std::string& reason, TimestampNs /*now*/) {
    Account& a = accounts_.at(c - 1);
    if (!a.killed || reason.find_first_not_of(" \t") == std::string::npos) return false;
    a.killed = false;
    return true;
}

bool AccountRisk::write_log_csv(const std::string& path) const {
    std::FILE* f = std::fopen(path.c_str(), "w");
    if (!f) return false;
    std::fprintf(f, "seq,now_ns,client,instrument,side,qty,px,result,symbol_result,value,limit,reservation\n");
    const std::uint64_t kept = std::min<std::uint64_t>(seq_, log_.size());
    for (std::uint64_t i = seq_ - kept; i < seq_; ++i) {
        const AccountDecisionRecord& r = log_[static_cast<std::size_t>(i % log_.size())];
        std::fprintf(f, "%llu,%lld,%u,%u,%s,%lld,%lld,%s,%s,%lld,%lld,%u\n", static_cast<unsigned long long>(r.seq),
                     static_cast<long long>(r.now), r.client, r.instrument, to_string(r.side),
                     static_cast<long long>(r.qty), static_cast<long long>(r.px), to_string(r.result),
                     to_string(r.symbol), static_cast<long long>(r.value), static_cast<long long>(r.limit), r.reservation);
    }
    return std::fclose(f) == 0;
}

bool AccountRisk::check_invariants(std::string* why) const {
    auto fail = [&](const std::string& s) {
        if (why) *why = s;
        return false;
    };
    for (std::size_t c = 0; c < accounts_.size(); ++c) {
        const Account& a = accounts_[c];
        AccountExposure sum;
        for (const PairId pid : a.pairs) {
            const Pair& p = pairs_[pid - 1];
            AccountExposure x;
            if (!value_pair(p.engine->exposure(), p.mark, x)) return fail("pair overflow");
            if (x.gross_notional != p.x.gross_notional || x.open_orders != p.x.open_orders || x.pnl != p.x.pnl) {
                return fail("pair " + std::to_string(pid) + " cache differs from its engine");
            }
            sum.gross_notional += x.gross_notional;
            sum.long_notional += x.long_notional;
            sum.short_notional += x.short_notional;
            sum.pnl += x.pnl;
            sum.open_orders += x.open_orders;
            std::string inner;
            if (!p.engine->check_invariants(&inner)) return fail("pair " + std::to_string(pid) + ": " + inner);
        }
        if (sum.gross_notional != a.x.gross_notional || sum.long_notional != a.x.long_notional ||
            sum.short_notional != a.x.short_notional || sum.pnl != a.x.pnl || sum.open_orders != a.x.open_orders) {
            return fail("account " + std::to_string(c + 1) + " totals differ from the sum of its pairs");
        }
        if (a.peak_gross > a.limits.max_gross_notional) return fail("account " + std::to_string(c + 1) + " gross above limit at approval");
        if (a.peak_open > a.limits.max_open_orders) return fail("account " + std::to_string(c + 1) + " open orders above limit");
    }
    return true;
}

}  // namespace oms
