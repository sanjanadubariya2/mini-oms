#include "desk.h"

#include "clock.h"
#include "rng.h"

#include <atomic>
#include <stdexcept>
#include <thread>

namespace oms {

// ================================================================ DeskShard

DeskShard::DeskShard(const InstrumentMaster& master, const DeskConfig& config, std::uint32_t shard, std::uint32_t shards)
    : master_(master), config_(config), shard_(shard), shards_(shards == 0 ? 1 : shards), publisher_(master),
      snapshots_(publisher_, config.snapshot_delay), feed_(master, config.feed, &snapshots_),
      by_instrument_(master.size()), load_(master.size()) {
    if (shard_ >= shards_) throw std::invalid_argument("shard index out of range");
    for (InstrumentId id = 1; id <= master.size(); ++id) {
        if (!owns(id)) continue;
        BookConfig b = config_.book;
        b.tick_size = master.at(id).tick_size;
        engines_.push_back(std::make_unique<MatchingEngine>(b));
    }
    t2t_.reserve(config_.latency_capacity);
    if (config_.record_md_delay) md_delay_.reserve(config_.latency_capacity);
    reports_.reserve(64);
}

std::uint32_t DeskShard::add_parent(const ParentSpec& spec, PairId pair, ParentId risk_parent, RiskResult registration) {
    if (!owns(spec.instrument)) throw std::logic_error("parent added to a shard that does not own its instrument");
    const std::size_t buckets = bucket_count(spec.start_sec, spec.end_sec, spec.slice_sec);
    std::vector<ScheduleStep> steps =
        build_schedule(spec.qty, spec.start_sec, spec.slice_sec, std::vector<Qty>(buckets, 1));  // TWAP
    auto strategy = std::make_unique<ScheduleStrategy>(spec.side, std::move(steps), spec.end_sec, spec.max_child);
    auto p = std::make_unique<Parent>(spec, std::move(strategy), *engines_[local(spec.instrument)]);
    p->pair = pair;
    p->risk_parent = risk_parent;
    p->registration = registration;
    p->phase = registration == RiskResult::Pass ? ParentPhase::Active : ParentPhase::Refused;
    // Every child could be refused and retried, so size for a few per bucket; growth is allowed.
    const std::size_t expect = static_cast<std::size_t>(spec.qty / std::max<Qty>(spec.max_child, 1)) + 4 * buckets + 16;
    p->oms.reserve(expect, expect);
    p->reservations.reserve(expect);
    const std::uint32_t slot = static_cast<std::uint32_t>(parents_.size());
    parents_.push_back(std::move(p));
    by_instrument_[spec.instrument - 1].push_back(slot);
    feed_.subscribe(spec.instrument);   // per-instrument subscription: only what some parent trades
    if (ledger_.size() < pair) ledger_.resize(pair);
    return slot;
}

ParentResult DeskShard::result(std::uint32_t slot) const {
    const Parent& p = *parents_.at(slot);
    ParentResult r;
    r.spec = p.spec;
    r.phase = p.phase;
    r.registration = p.registration;
    const OmsStats& s = p.oms.stats();
    r.filled = p.spec.side == Side::Buy ? s.bought_qty : s.sold_qty;
    r.notional = p.spec.side == Side::Buy ? s.buy_notional : s.sell_notional;
    r.orders = s.orders;
    r.intents = p.intents;
    r.refusals = p.refusals;
    return r;
}

void DeskShard::drain(Parent& p) {
    reports_.clear();
    p.gateway.poll_reports(reports_);
    PositionLedger& led = ledger_[p.pair - 1];
    for (const ExecReport& r : reports_) {
        const std::size_t before = p.oms.fills().size();
        p.oms.on_exec_report(r);
        // The ledger takes only fills the OMS accepted (duplicates and anomalies are not fills).
        const std::vector<Fill>& fills = p.oms.fills();
        for (std::size_t k = before; k < fills.size(); ++k) {
            const Fill& f = fills[k];
            if (f.side == Side::Buy) {
                led.position += f.qty;
                led.bought += f.qty;
                led.buy_notional += f.px * f.qty;
            } else {
                led.position -= f.qty;
                led.sold += f.qty;
                led.sell_notional += f.px * f.qty;
            }
            ++led.fills;
        }
        if (r.order_id >= 1 && r.order_id <= p.reservations.size()) {
            if (const Order* o = p.oms.find(r.order_id)) {
                risk_->sync(p.pair, p.reservations[static_cast<std::size_t>(r.order_id - 1)], *o);
            }
        }
    }
}

void DeskShard::on_packet(const SymTick& m, std::int64_t t0_ns, std::int64_t start_ns) {
    ++packets_;
    const InstrumentId id = m.instrument;
    if (!master_.valid(id)) {
        ++unknown_;
        feed_.on_tick(m);  // counted there too, and the channel sequence is tracked
        return;
    }
    const bool mine = owns(id);
    if (mine) {
        // Exchange side: the book sees every update; the publisher keeps the snapshot source.
        engines_[local(id)]->on_tick(m.tick);
        publisher_.on_publish(m);
    }
    const bool received = !channel_drops(config_.loss_seed, m.channel_seq, config_.loss_ppm);
    FeedOutcome out = FeedOutcome::NotSubscribed;
    if (received) {
        out = feed_.on_tick(m);
    } else if (mine) {
        ++lost_;
    }
    snapshots_.advance();
    if (snapshots_.pending() > 0) snapshots_.deliver(feed_);
    if (!mine) return;

    InstrumentLoad& L = load_[id - 1];
    ++L.updates;
    if (config_.record_md_delay) {
        const std::int64_t delay = start_ns - t0_ns;
        if (md_delay_.size() < md_delay_.capacity()) md_delay_.push_back(delay);
        L.delay_sum += delay;
        L.delay_max = std::max(L.delay_max, delay);
    }
    const std::vector<std::uint32_t>& slots = by_instrument_[id - 1];
    if (slots.empty()) return;
    // Resting orders may have traded on this update: their reports first.
    MatchingEngine& eng = *engines_[local(id)];
    for (const std::uint32_t s : slots) {
        Parent& p = *parents_[s];
        if (eng.has_reports(p.gateway.session())) drain(p);
    }
    if (out != FeedOutcome::Applied) return;  // only a fresh, usable update drives the strategies
    const MarketState& st = feed_.state(id);
    const bool usable = feed_.usable(id);
    for (const std::uint32_t s : slots) run_parent(s, st, usable, t0_ns);
}

void DeskShard::run_parent(std::uint32_t slot, const MarketState& m, bool usable, std::int64_t t0_ns) {
    Parent& p = *parents_[slot];
    if (p.phase != ParentPhase::Active || p.waiting) return;  // one risk request in flight per parent
    const std::optional<OrderIntent> intent = p.strategy->on_market(m, p.oms.view(m.last));
    if (!intent) return;
    ++p.intents;
    p.waiting = true;
    p.intent = *intent;
    ++pending_;
    risk_->check(slot, p.pair, p.risk_parent, *intent, m, !usable, m.ts_ns, t0_ns);
}

void DeskShard::on_decision(std::uint32_t slot, const AccountDecision& d, std::int64_t t0_ns) {
    Parent& p = *parents_.at(slot);
    if (!p.waiting) throw std::logic_error("risk decision for a parent with no request outstanding");
    p.waiting = false;
    --pending_;
    if (d.result != AccountResult::Pass) {
        ++p.refusals;
        ++refusals_[static_cast<std::size_t>(d.result)];
        return;
    }
    const InstrumentId id = p.spec.instrument;
    const OrderId oid = p.execution.send(p.intent, feed_.state(id).ts_ns);
    if (p.reservations.size() < oid) p.reservations.resize(static_cast<std::size_t>(oid), 0);
    p.reservations[static_cast<std::size_t>(oid - 1)] = d.id;
    ++orders_;
    const std::int64_t lat = mono_ns() - t0_ns;
    if (t2t_.size() < t2t_.capacity()) {
        t2t_.push_back(lat);
    } else {
        ++t2t_dropped_;
    }
    InstrumentLoad& L = load_[id - 1];
    ++L.orders;
    L.t2t_sum += lat;
    L.t2t_max = std::max(L.t2t_max, lat);
    drain(p);  // in-process book: the ACK and fills are already waiting
}

// ================================================================ Desk

Desk::Desk(const InstrumentMaster& master, DeskConfig config, RiskLimits symbol_limits, std::uint32_t shards)
    : master_(master), config_(config), risk_(master, symbol_limits, 1 << 16, 16) {
    if (shards == 0) throw std::invalid_argument("at least one shard");
    for (std::uint32_t s = 0; s < shards; ++s) shards_.push_back(std::make_unique<DeskShard>(master, config_, s, shards));
}

std::uint32_t Desk::add_parent(const ParentSpec& spec, TimestampNs now) {
    if (!master_.valid(spec.instrument)) {
        throw std::invalid_argument("parent order: unknown instrument id " + std::to_string(spec.instrument));
    }
    if (spec.client < 1 || spec.client > risk_.accounts()) {
        throw std::invalid_argument("parent order: unknown client id " + std::to_string(spec.client));
    }
    if (spec.qty <= 0 || spec.max_child <= 0 || spec.slice_sec <= 0 || spec.end_sec <= spec.start_sec) {
        throw std::invalid_argument("parent order: quantity, child size, slice and window must be positive");
    }
    const PairId pair = risk_.pair(spec.client, spec.instrument);
    RiskResult why = RiskResult::Pass;
    const ParentId rp = risk_.register_parent(pair, spec.side, spec.qty, now, &why);
    const std::uint32_t shard = (spec.instrument - 1) % static_cast<std::uint32_t>(shards_.size());
    const std::uint32_t local = shards_[shard]->add_parent(spec, pair, rp, why);
    slots_.push_back(Slot{shard, local});
    return static_cast<std::uint32_t>(slots_.size() - 1);
}

ParentResult Desk::result(std::uint32_t parent) const {
    const Slot& s = slots_.at(parent);
    return shards_[s.shard]->result(s.local);
}

const OMS& Desk::parent_oms(std::uint32_t parent) const {
    const Slot& s = slots_.at(parent);
    return shards_[s.shard]->parent_oms(s.local);
}

const PositionLedger& Desk::ledger(ClientId c, InstrumentId i) const {
    const PairId p = risk_.find_pair(c, i);
    if (p == kNoPair) return empty_ledger_;
    return shards_[(i - 1) % shards_.size()]->ledger(p);
}

bool Desk::check_invariants(std::string* why) const {
    auto fail = [&](const std::string& s) {
        if (why) *why = s;
        return false;
    };
    std::vector<Qty> oms_pos(risk_.pairs() + 1, 0);
    std::vector<std::uint64_t> oms_fills(risk_.pairs() + 1, 0);
    for (std::uint32_t k = 0; k < slots_.size(); ++k) {
        const ParentResult r = result(k);
        const OMS& o = parent_oms(k);
        std::string inner;
        if (!o.check_invariants(&inner)) return fail("parent " + std::to_string(k) + " OMS: " + inner);
        const PairId p = risk_.find_pair(r.spec.client, r.spec.instrument);
        oms_pos[p] += o.view(0).position;
        oms_fills[p] += o.fills().size();
        if (r.filled > r.spec.qty) return fail("parent " + std::to_string(k) + " over-filled");
    }
    for (PairId p = 1; p <= risk_.pairs(); ++p) {
        const InstrumentId i = risk_.instrument_of(p);
        const PositionLedger& led = shards_[(i - 1) % shards_.size()]->ledger(p);
        const Qty risk_pos = risk_.pair_risk(p).exposure().position;
        if (led.position != oms_pos[p] || led.position != risk_pos || led.fills != oms_fills[p]) {
            return fail("pair " + std::to_string(p) + ": ledger " + std::to_string(led.position) + ", OMS " +
                        std::to_string(oms_pos[p]) + ", risk " + std::to_string(risk_pos));
        }
    }
    return risk_.check_invariants(why);
}

namespace {

class InlineRiskPort final : public RiskPort {
public:
    InlineRiskPort(AccountRisk& risk, DeskShard& shard) : risk_(risk), shard_(shard) {}
    void check(std::uint32_t slot, PairId pair, ParentId parent, const OrderIntent& intent, const MarketState& m,
               bool stale, TimestampNs now, std::int64_t t0_ns) override {
        const AccountDecision d = risk_.check_and_reserve(pair, parent, intent, m, stale, now);
        shard_.on_decision(slot, d, t0_ns);
    }
    void sync(PairId pair, ReservationId id, const Order& o) override { risk_.sync(pair, id, o); }

private:
    AccountRisk& risk_;
    DeskShard&   shard_;
};

void wait_once(WaitPolicy w) {
    if (w == WaitPolicy::Spin) {
        cpu_relax();
    } else {
        std::this_thread::yield();
    }
}

// Paced replay: packet k is due at begin + k / rate seconds.
std::int64_t due_ns(std::int64_t begin, std::size_t k, std::uint64_t rate) {
    return begin + static_cast<std::int64_t>((static_cast<u128>(k) * 1'000'000'000u) / rate);
}

}  // namespace

DeskRunStats Desk::run(const std::vector<SymTick>& stream, const DeskRunConfig& rc) {
    if (rc.wait == WaitPolicy::Block) throw std::invalid_argument("the desk offers spin or yield waits only");
    if (rc.threads == DeskThreads::Single) return run_single(stream, rc);
    if (rc.shards != shards_.size()) throw std::invalid_argument("run shards must match the desk's shards");
    return run_sharded(stream, rc);
}

DeskRunStats Desk::run_single(const std::vector<SymTick>& stream, const DeskRunConfig& rc) {
    std::vector<std::unique_ptr<InlineRiskPort>> ports;
    for (auto& s : shards_) {
        ports.push_back(std::make_unique<InlineRiskPort>(risk_, *s));
        s->set_risk(ports.back().get());
    }
    DeskRunStats st;
    st.cpu_start = process_cpu();
    const std::int64_t begin = mono_ns();
    for (std::size_t k = 0; k < stream.size(); ++k) {
        std::int64_t t0;
        if (rc.rate > 0) {
            t0 = due_ns(begin, k, rc.rate);
            while (mono_ns() < t0) cpu_relax();
        } else {
            t0 = mono_ns();
        }
        const std::int64_t start = rc.rate > 0 ? mono_ns() : t0;
        for (auto& s : shards_) s->on_packet(stream[k], t0, start);
    }
    st.wall_ns = mono_ns() - begin;
    st.cpu_end = process_cpu();
    st.packets = stream.size();
    for (auto& s : shards_) s->set_risk(nullptr);
    return st;
}

// ---------------------------------------------------------------- sharded

namespace {

struct RiskRequest {
    enum class Kind : std::uint8_t { Check, Sync, Done };
    Kind          kind   = Kind::Check;
    bool          stale  = false;
    std::uint32_t slot   = 0;
    PairId        pair   = kNoPair;
    ParentId      parent = 0;
    ReservationId rid    = 0;
    OrderIntent   intent;
    MarketState   m;
    TimestampNs   now    = 0;
    std::int64_t  t0_ns  = 0;
    std::int64_t  enq_ns = 0;
    Order         order;
};

struct RiskReply {
    std::uint32_t   slot = 0;
    AccountDecision d;
    std::int64_t    t0_ns  = 0;
    std::int64_t    enq_ns = 0;
};

struct ShardLink {
    ShardLink(std::size_t req_cap, std::size_t rep_cap) : requests(req_cap), replies(rep_cap) {}
    SpscRing<RiskRequest> requests;   // shard -> risk (producer: the shard thread)
    SpscRing<RiskReply>   replies;    // risk -> shard (producer: the risk thread)
};

// Shard side of the risk link. Pushes spin when the request ring is full: the risk thread never
// blocks (the reply ring holds at least one reply per parent of the shard, and a parent has at
// most one request outstanding), so it always drains the ring again. Nothing is ever dropped.
class ThreadedRiskPort final : public RiskPort {
public:
    ThreadedRiskPort(ShardLink& link, WaitPolicy wait, const std::atomic<bool>& abort)
        : link_(link), wait_(wait), abort_(abort) {}
    void check(std::uint32_t slot, PairId pair, ParentId parent, const OrderIntent& intent, const MarketState& m,
               bool stale, TimestampNs now, std::int64_t t0_ns) override {
        RiskRequest& r = scratch_;
        r.kind = RiskRequest::Kind::Check;
        r.stale = stale;
        r.slot = slot;
        r.pair = pair;
        r.parent = parent;
        r.intent = intent;
        r.m = m;
        r.now = now;
        r.t0_ns = t0_ns;
        push(r);
    }
    void sync(PairId pair, ReservationId id, const Order& o) override {
        RiskRequest& r = scratch_;
        r.kind = RiskRequest::Kind::Sync;
        r.pair = pair;
        r.rid = id;
        r.order = o;
        push(r);
    }
    void done() {
        scratch_.kind = RiskRequest::Kind::Done;
        push(scratch_);
    }

private:
    void push(RiskRequest& r) {
        r.enq_ns = mono_ns();
        while (!link_.requests.try_push(r)) {
            if (abort_.load(std::memory_order_relaxed)) throw StageAborted();
            wait_once(wait_);
        }
    }
    ShardLink&               link_;
    WaitPolicy               wait_;
    const std::atomic<bool>& abort_;
    RiskRequest              scratch_;
};

}  // namespace

DeskRunStats Desk::run_sharded(const std::vector<SymTick>& stream, const DeskRunConfig& rc) {
    const std::size_t K = shards_.size();
    std::vector<std::unique_ptr<ShardLink>> links;
    for (std::size_t s = 0; s < K; ++s) {
        links.push_back(std::make_unique<ShardLink>(rc.request_ring, shards_[s]->parents() + 16));
    }
    std::atomic<bool> abort{false};
    std::vector<std::unique_ptr<ThreadedRiskPort>> ports;
    for (std::size_t s = 0; s < K; ++s) {
        ports.push_back(std::make_unique<ThreadedRiskPort>(*links[s], rc.wait, abort));
        shards_[s]->set_risk(ports.back().get());
    }
    std::vector<std::vector<std::int64_t>> reply_wait(K);
    for (auto& v : reply_wait) v.reserve(config_.latency_capacity / K + 1);
    std::vector<std::int64_t> risk_wait;
    risk_wait.reserve(config_.latency_capacity);

    DeskRunStats st;
    st.cpu_start = process_cpu();
    const std::int64_t begin = mono_ns() + 2'000'000;  // a common start, 2 ms ahead: every thread is up by then
    auto on_error = [&abort] { abort.store(true, std::memory_order_relaxed); };

    // Risk thread: the only writer of AccountRisk while the shards run.
    StageThread risk_thread;
    risk_thread.start("desk-risk", rc.cpus.size() > K ? rc.cpus[K] : -1, [&] {
        std::size_t done = 0;
        while (done < K) {
            bool work = false;
            for (std::size_t s = 0; s < K; ++s) {
                // Round robin, a bounded batch per shard: a busy shard cannot starve the others.
                for (int n = 0; n < 64; ++n) {
                    const RiskRequest* r = links[s]->requests.peek();
                    if (!r) break;
                    work = true;
                    const std::int64_t now = mono_ns();
                    if (r->kind == RiskRequest::Kind::Check) {
                        if (risk_wait.size() < risk_wait.capacity()) risk_wait.push_back(now - r->enq_ns);
                        RiskReply rep;
                        rep.slot = r->slot;
                        rep.d = risk_.check_and_reserve(r->pair, r->parent, r->intent, r->m, r->stale, r->now);
                        rep.t0_ns = r->t0_ns;
                        rep.enq_ns = mono_ns();
                        while (!links[s]->replies.try_push(rep)) {  // cannot happen (sized), but never drop
                            if (abort.load(std::memory_order_relaxed)) throw StageAborted();
                            wait_once(rc.wait);
                        }
                    } else if (r->kind == RiskRequest::Kind::Sync) {
                        risk_.sync(r->pair, r->rid, r->order);
                    } else {
                        ++done;
                    }
                    links[s]->requests.pop();
                }
            }
            if (!work) {
                if (abort.load(std::memory_order_relaxed)) throw StageAborted();
                wait_once(rc.wait);
            }
        }
    }, on_error);

    std::vector<std::unique_ptr<StageThread>> shard_threads;
    for (std::size_t s = 0; s < K; ++s) {
        shard_threads.push_back(std::make_unique<StageThread>());
        shard_threads.back()->start("desk-shard" + std::to_string(s), rc.cpus.size() > s ? rc.cpus[s] : -1, [&, s] {
            DeskShard& shard = *shards_[s];
            ShardLink& link = *links[s];
            std::vector<std::int64_t>& rw = reply_wait[s];
            auto poll = [&] {
                RiskReply rep;
                bool any = false;
                while (link.replies.try_pop(rep)) {
                    if (rw.size() < rw.capacity()) rw.push_back(mono_ns() - rep.enq_ns);
                    shard.on_decision(rep.slot, rep.d, rep.t0_ns);
                    any = true;
                }
                return any;
            };
            auto settle = [&] {
                while (shard.pending() > 0) {
                    if (!poll()) {
                        if (abort.load(std::memory_order_relaxed)) throw StageAborted();
                        wait_once(rc.wait);
                    }
                }
            };
            while (mono_ns() < begin) cpu_relax();
            for (std::size_t k = 0; k < stream.size(); ++k) {
                std::int64_t t0;
                if (rc.rate > 0) {
                    t0 = due_ns(begin, k, rc.rate);
                    if (shard.owns(stream[k].instrument)) {
                        while (mono_ns() < t0) {
                            poll();
                            cpu_relax();
                        }
                    }
                } else {
                    t0 = mono_ns();
                }
                const std::int64_t start = rc.rate > 0 ? mono_ns() : t0;
                shard.on_packet(stream[k], t0, start);
                if ((k & 15) == 0 || shard.pending() > 0) poll();
                if (rc.lockstep) settle();
                if ((k & 1023) == 0 && abort.load(std::memory_order_relaxed)) throw StageAborted();
            }
            settle();
            ports[s]->done();
        }, on_error);
    }

    for (auto& t : shard_threads) t->join();
    risk_thread.join();
    st.wall_ns = mono_ns() - begin;
    st.cpu_end = process_cpu();
    st.packets = stream.size();
    for (auto& s : shards_) s->set_risk(nullptr);

    // First real error wins; StageAborted only says "someone else failed".
    std::exception_ptr first;
    auto take = [&first](const StageThread& t) {
        if (!t.failed() || first) return;
        try {
            t.rethrow();
        } catch (const StageAborted&) {
        } catch (...) {
            first = std::current_exception();
        }
    };
    for (auto& t : shard_threads) take(*t);
    take(risk_thread);
    if (!first && abort.load()) first = std::make_exception_ptr(std::runtime_error("desk run aborted"));
    if (first) std::rethrow_exception(first);

    for (std::size_t s = 0; s < K; ++s) {
        st.requests.push_back({links[s]->requests.capacity(), links[s]->requests.high_water(),
                               links[s]->requests.full_events(), links[s]->requests.pushes()});
        st.replies.push_back({links[s]->replies.capacity(), links[s]->replies.high_water(),
                              links[s]->replies.full_events(), links[s]->replies.pushes()});
        st.reply_wait.insert(st.reply_wait.end(), reply_wait[s].begin(), reply_wait[s].end());
        const StageThread& t = *shard_threads[s];
        st.threads.push_back({t.name(), t.cpu(), t.pinned(), t.cpu_ns(), t.wall_ns()});
    }
    st.threads.push_back({risk_thread.name(), risk_thread.cpu(), risk_thread.pinned(), risk_thread.cpu_ns(),
                          risk_thread.wall_ns()});
    st.risk_queue_wait = std::move(risk_wait);
    return st;
}

}  // namespace oms
