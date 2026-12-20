// The multi-instrument, multi-client desk, single-threaded and sharded (upgrade Phase 6).
#include "check.h"
#include "desk.h"
#include "synthetic_md.h"

#include <cstdio>
#include <string>
#include <vector>

using namespace oms;

namespace {

Workload workload(std::size_t symbols, std::size_t messages, int skew = 0, std::uint64_t seed = 3) {
    UniverseConfig c;
    c.synthetic_symbols = symbols;
    c.messages = messages;
    c.skew = skew;
    c.seed = seed;
    return make_workload(c);
}

RiskLimits symbol_limits() {
    RiskLimits l;
    l.max_loss = kNoLimit;
    l.max_orders_per_window = kNoLimit;
    return l;
}

AccountLimits loose() {
    AccountLimits a;
    a.max_gross_notional = kNoLimit;
    return a;
}

ParentSpec parent(ClientId c, InstrumentId i, Side side, Qty qty) {
    ParentSpec p;
    p.client = c;
    p.instrument = i;
    p.side = side;
    p.qty = qty;
    p.slice_sec = 1'800;
    p.max_child = 100;
    return p;
}

bool invariants(const Desk& d) {
    std::string why;
    if (d.check_invariants(&why)) return true;
    std::fprintf(stderr, "    desk invariant broken: %s\n", why.c_str());
    return false;
}

DeskRunConfig st() { return DeskRunConfig{}; }

DeskRunConfig mt(std::uint32_t shards, bool lockstep, std::size_t ring = 1'024, WaitPolicy w = WaitPolicy::Yield) {
    DeskRunConfig r;
    r.threads = DeskThreads::Sharded;
    r.shards = shards;
    r.lockstep = lockstep;
    r.request_ring = ring;
    r.wait = w;
    return r;
}

// Every instrument gets two parents from different clients, on opposite sides, plus one more buy
// for client 1 on instrument 1 (two parents of one client on one symbol).
void standard_parents(Desk& d, const InstrumentMaster& m, std::uint32_t clients) {
    for (const Instrument& in : m.all()) {
        d.add_parent(parent((in.id - 1) % clients + 1, in.id, Side::Buy, 600));
        d.add_parent(parent(in.id % clients + 1, in.id, Side::Sell, 400));
    }
    d.add_parent(parent(1, 1, Side::Buy, 300));
}

bool same_results(const Desk& a, const Desk& b) {
    if (a.parents() != b.parents()) return false;
    bool ok = true;
    for (std::uint32_t k = 0; k < a.parents(); ++k) {
        const ParentResult x = a.result(k), y = b.result(k);
        const std::vector<Fill>& fx = a.parent_oms(k).fills();
        const std::vector<Fill>& fy = b.parent_oms(k).fills();
        bool same = x.filled == y.filled && x.notional == y.notional && x.orders == y.orders && fx.size() == fy.size();
        for (std::size_t i = 0; same && i < fx.size(); ++i) same = fx[i].qty == fy[i].qty && fx[i].px == fy[i].px;
        if (!same) {
            std::fprintf(stderr, "    parent %u differs: filled %lld vs %lld, orders %llu vs %llu\n", k,
                         static_cast<long long>(x.filled), static_cast<long long>(y.filled),
                         static_cast<unsigned long long>(x.orders), static_cast<unsigned long long>(y.orders));
            ok = false;
        }
    }
    return ok;
}

struct Run {
    Workload w;
    std::unique_ptr<Desk> desk;
    DeskRunStats stats;
};

Run run(std::size_t symbols, std::uint32_t shards, const DeskRunConfig& rc, AccountLimits acct = loose(),
        DeskConfig cfg = {}, std::size_t messages = 20'000, int skew = 0) {
    Run r{workload(symbols, messages, skew), nullptr, {}};
    r.desk = std::make_unique<Desk>(r.w.master, cfg, symbol_limits(), shards);
    for (int c = 0; c < 3; ++c) r.desk->add_account("c" + std::to_string(c + 1), acct);
    standard_parents(*r.desk, r.w.master, 3);
    r.stats = r.desk->run(r.w.stream, rc);
    return r;
}

// ---------------------------------------------------------------- single-threaded

void test_parents_on_one_symbol_and_independent_positions() {
    Run r = run(4, 1, st());
    Desk& d = *r.desk;
    // Instrument 1: client 1 has two buy parents (600 and 300), client 2 a sell parent (400).
    const ParentResult a = d.result(0), b = d.result(static_cast<std::uint32_t>(d.parents() - 1)), s = d.result(1);
    CHECK(a.spec.client == 1 && b.spec.client == 1 && a.spec.instrument == 1 && b.spec.instrument == 1);
    CHECK(a.filled == 600 && b.filled == 300 && s.filled == 400);
    // Each parent's OMS holds only its own children.
    CHECK(d.parent_oms(0).view(0).position == 600 && d.parent_oms(static_cast<std::uint32_t>(d.parents() - 1)).view(0).position == 300);
    // Per (client, instrument) positions: client 1 long 900 on 1, client 2 short 400 on 1.
    CHECK(d.ledger(1, 1).position == 900 && d.ledger(2, 1).position == -400);
    CHECK(d.ledger(3, 1).position == 0 && d.ledger(3, 1).fills == 0);
    CHECK(d.ledger(1, 1).bought == 900 && d.ledger(1, 1).sold == 0);
    CHECK(invariants(d));
    // Every parent complete, every order approved.
    for (std::uint32_t k = 0; k < d.parents(); ++k) CHECK(d.result(k).filled == d.result(k).spec.qty);
    CHECK(d.risk().decisions() == d.shard(0).orders_sent());
}

void test_deterministic() {
    Run a = run(6, 1, st()), b = run(6, 1, st());
    CHECK(same_results(*a.desk, *b.desk));
    CHECK(a.desk->shard(0).orders_sent() == b.desk->shard(0).orders_sent());
}

void test_shared_account_limit_across_symbols() {
    AccountLimits acct = loose();
    acct.max_gross_notional = 30'00'000 * kPaisePerRupee;  // Rs 30 lakh per client: binds
    Run r = run(6, 1, st(), acct);
    Desk& d = *r.desk;
    CHECK(d.risk().count(AccountResult::GrossExposure) > 0);
    for (ClientId c = 1; c <= 3; ++c) CHECK(d.risk().peak_gross(c) <= acct.max_gross_notional);
    CHECK(invariants(d));
    // No single pair would have been refused on its own: the pair engines refused nothing.
    CHECK(d.risk().count(AccountResult::SymbolRefused) == 0);
}

void test_invalid_ids() {
    const Workload w = workload(3, 3'000);
    Desk d(w.master, DeskConfig{}, symbol_limits(), 1);
    d.add_account("c1", loose());
    CHECK_THROWS(d.add_parent(parent(1, 0, Side::Buy, 100)));     // no instrument 0
    CHECK_THROWS(d.add_parent(parent(1, 4, Side::Buy, 100)));     // beyond the master
    CHECK_THROWS(d.add_parent(parent(2, 1, Side::Buy, 100)));     // no client 2
    CHECK_THROWS(d.add_parent(parent(1, 1, Side::Buy, 0)));       // bad quantity
    CHECK(d.parents() == 0);
    d.add_parent(parent(1, 1, Side::Buy, 300));
    // Packets for unknown instruments are counted and dropped; nothing else changes.
    std::vector<SymTick> noisy;
    for (const SymTick& t : w.stream) {
        noisy.push_back(t);
        if (t.channel_seq % 100 == 0) {
            SymTick bad = t;
            bad.instrument = 77;
            noisy.push_back(bad);
        }
    }
    for (std::size_t i = 0; i < noisy.size(); ++i) noisy[i].channel_seq = i + 1;
    d.run(noisy, st());
    CHECK(d.shard(0).unknown_instrument() == w.stream.size() / 100);
    CHECK(d.result(0).filled == 300 && invariants(d));
    // A parent risk refuses at registration is kept, inactive.
    RiskLimits small = symbol_limits();
    small.max_parent_qty = 100;
    Desk d2(w.master, DeskConfig{}, small, 1);
    d2.add_account("c1", loose());
    d2.add_parent(parent(1, 1, Side::Buy, 500));
    CHECK(d2.result(0).phase == ParentPhase::Refused && d2.result(0).registration == RiskResult::ParentQtyTooLarge);
    d2.run(w.stream, st());
    CHECK(d2.result(0).filled == 0 && d2.result(0).intents == 0);
}

void test_sparse_and_uneven_rates() {
    // Zipf rates over 30 instruments: the last ones get only a handful of updates.
    const Workload w = workload(30, 3'000, 1);
    CHECK(w.offered.front() > 10 * w.offered.back());
    Desk d(w.master, DeskConfig{}, symbol_limits(), 1);
    d.add_account("c1", loose());
    for (const Instrument& in : w.master.all()) d.add_parent(parent(1, in.id, Side::Buy, 3'000));
    d.run(w.stream, st());
    bool bounded = true, busy_complete = true;
    for (std::uint32_t k = 0; k < d.parents(); ++k) {
        const ParentResult r = d.result(k);
        const std::uint64_t updates = w.offered[r.spec.instrument - 1];
        // A child needs an update to be decided on: at most one child (<= 100 shares) per update.
        bounded = bounded && static_cast<std::uint64_t>(r.orders) <= updates && r.filled <= static_cast<Qty>(updates) * 100;
        if (updates >= 200) busy_complete = busy_complete && r.filled == r.spec.qty;
    }
    CHECK(bounded && busy_complete);
    CHECK(w.offered[29] * 100 < 3'000 && d.result(29).filled < 3'000);  // too few updates to finish: an underfill
    CHECK(invariants(d));
}

void test_symbol_specific_recovery_in_the_desk() {
    DeskConfig lossy;
    lossy.loss_ppm = 200;  // a few packets: some instruments lose one, others none
    lossy.snapshot_delay = 16;
    Run clean = run(6, 1, st());
    Run lost = run(6, 1, st(), loose(), lossy);
    const MultiFeedHandler& f = lost.desk->shard(0).feed();
    const SymbolFeedStats t = f.totals();
    CHECK(lost.desk->shard(0).lost() > 0 && t.recoveries > 0 && t.recovered + f.count(SymPhase::Recovering) == t.recoveries);
    CHECK(f.count(SymPhase::Stale) == 0);
    CHECK(invariants(*lost.desk));
    // Instruments that never lost an update trade exactly as in the clean run.
    std::size_t compared = 0;
    for (std::uint32_t k = 0; k < clean.desk->parents(); ++k) {
        const InstrumentId i = clean.desk->result(k).spec.instrument;
        if (f.stats(i).gaps != 0) continue;
        ++compared;
        CHECK(clean.desk->result(k).notional == lost.desk->result(k).notional);
        CHECK(clean.desk->result(k).orders == lost.desk->result(k).orders);
    }
    CHECK(compared > 0);
}

// ---------------------------------------------------------------- sharded

void test_lockstep_sharded_matches_single() {
    Run single = run(7, 1, st());
    for (const WaitPolicy w : {WaitPolicy::Yield, WaitPolicy::Spin}) {
        for (std::uint32_t k : {2u, 3u}) {
            Run sh = run(7, k, mt(k, true, 1'024, w));
            CHECK(same_results(*single.desk, *sh.desk));
            CHECK(invariants(*sh.desk));
        }
    }
}

void test_free_running_sharded_is_consistent() {
    Run sh = run(8, 2, mt(2, false));
    CHECK(invariants(*sh.desk));
    // Free-running results depend on timing (B19). Unpaced, a shard can run through the day's packets
    // while its parents' risk decisions wait (risk thread descheduled), so completion varies from run
    // to run: below 50% in 3 of 40 runs here. What must always hold: never over the parent, the
    // invariants, and some progress. Completion is checked in lockstep, where it is deterministic.
    Qty filled = 0, wanted = 0;
    for (std::uint32_t k = 0; k < sh.desk->parents(); ++k) {
        CHECK(sh.desk->result(k).filled <= sh.desk->result(k).spec.qty);
        filled += sh.desk->result(k).filled;
        wanted += sh.desk->result(k).spec.qty;
    }
    CHECK(filled > 0 && filled <= wanted);
    CHECK(sh.stats.requests.size() == 2 && sh.stats.threads.size() == 3);
    for (const QueueStats& q : sh.stats.requests) CHECK(q.high_water <= q.capacity && q.pushes > 0);
    for (const QueueStats& q : sh.stats.replies) CHECK(q.full_events == 0);  // sized never to fill
}

// Orders on instruments owned by different shards share one account limit: decided centrally.
void test_shared_limit_holds_across_shards() {
    AccountLimits acct = loose();
    acct.max_gross_notional = 30'00'000 * kPaisePerRupee;
    acct.max_open_orders = 4;
    for (int rep = 0; rep < 3; ++rep) {
        Run sh = run(9, 3, mt(3, false, 8), acct);
        Desk& d = *sh.desk;
        CHECK(d.risk().count(AccountResult::GrossExposure) + d.risk().count(AccountResult::OpenOrderLimit) > 0);
        for (ClientId c = 1; c <= 3; ++c) {
            CHECK(d.risk().peak_gross(c) <= acct.max_gross_notional);
            CHECK(d.risk().peak_open(c) <= acct.max_open_orders);
        }
        CHECK(invariants(d));
    }
}

void test_saturated_request_ring_loses_nothing() {
    Run single = run(5, 1, st());
    Run sh = run(5, 2, mt(2, true, 1));  // one slot: the shard waits on nearly every push
    std::uint64_t full = 0;
    for (const QueueStats& q : sh.stats.requests) full += q.full_events;
    CHECK(full > 0);
    CHECK(same_results(*single.desk, *sh.desk));
    CHECK(invariants(*sh.desk));
}

void test_repeated_runs_start_and_stop_cleanly() {
    for (int i = 0; i < 10; ++i) {
        Run sh = run(3, 2, mt(2, i % 2 == 0), loose(), DeskConfig{}, 3'000);
        CHECK(invariants(*sh.desk));
    }
}

void test_run_config_is_checked() {
    const Workload w = workload(2, 500);
    Desk d(w.master, DeskConfig{}, symbol_limits(), 2);
    d.add_account("c1", loose());
    CHECK_THROWS(d.run(w.stream, mt(3, false)));   // shard count differs from the desk's
    DeskRunConfig b = mt(2, false);
    b.wait = WaitPolicy::Block;
    CHECK_THROWS(d.run(w.stream, b));
}

}  // namespace

int main() {
    test_parents_on_one_symbol_and_independent_positions();
    test_deterministic();
    test_shared_account_limit_across_symbols();
    test_invalid_ids();
    test_sparse_and_uneven_rates();
    test_symbol_specific_recovery_in_the_desk();
    test_lockstep_sharded_matches_single();
    test_free_running_sharded_is_consistent();
    test_shared_limit_holds_across_shards();
    test_saturated_request_ring_loses_nothing();
    test_repeated_runs_start_and_stop_cleanly();
    test_run_config_is_checked();
    return check_summary("desk");
}
