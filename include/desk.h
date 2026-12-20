#pragma once

// Multi-instrument, multi-client execution desk (upgrade Phase 6).
//
//   channel (MdPacketV2 updates, all instruments)
//        |
//   DeskShard  (owns a set of instruments: instrument id i with (i - 1) % shards == shard)
//     exchange side, simulated in-process:  MatchingEngine per instrument (synthetic depth),
//                                           SymbolPublisher + SnapshotService
//     client side:  MultiFeedHandler (per-instrument state, subscriptions, symbol-sequence
//                   recovery) -> the parents on that instrument, each with its own
//                   ScheduleStrategy, OMS, exchange session and child orders
//                   PositionLedger per (client, instrument), built from the fills
//        |  check / sync                       ^ decision
//   AccountRisk  (one owner: inline in the single-threaded desk, its own thread when sharded)
//
// Why per-parent OMS: a parent's strategy measures its progress from "filled + working" of its
// own children (ScheduleStrategy reads it from the PositionView). Two parents on one instrument
// must not see each other's children, so each parent has its own OMS and its own exchange
// session. Positions per (client, instrument) are kept separately by the ledger, and risk per
// (client, instrument) by the AccountRisk pair engines: three independent records of the same
// fills, which check_invariants() compares.
//
// What is simulated: the exchange matching engines run inside the shard (in-process, like the
// `--fill-model book` mode of earlier phases); their liquidity is synthetic depth derived from
// each update's volume. The network order path (TCP, Phase 3 sessions) still serves the
// single-instrument program only.

#include "account_risk.h"
#include "execution.h"
#include "instrument.h"
#include "matching_engine.h"
#include "multi_md.h"
#include "oms.h"
#include "spsc_ring.h"
#include "strategy.h"
#include "threading.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace oms {

struct ParentSpec {
    ClientId     client     = kNoClient;
    InstrumentId instrument = kNoInstrument;
    Side         side       = Side::Buy;
    Qty          qty        = 0;
    std::int32_t start_sec  = 9 * 3600 + 30 * 60;
    std::int32_t end_sec    = 15 * 3600;
    std::int32_t slice_sec  = 600;   // TWAP bucket
    Qty          max_child  = 100;
};

struct DeskConfig {
    BookConfig      book;            // per-instrument engine; tick size is taken from the instrument
    MultiFeedConfig feed;
    std::uint64_t   snapshot_delay = 64;   // channel packets between a snapshot request and its delivery
    std::uint32_t   loss_ppm  = 0;         // channel packets lost before the feed handler (deterministic)
    std::uint64_t   loss_seed = 1;
    std::size_t     latency_capacity = 1 << 20;  // tick-to-send samples kept per shard
    bool            record_md_delay = false;      // per-packet start delay (paced runs)
    DeskConfig() {
        book.capacity = 256;          // resting orders preallocated per instrument (grows if needed)
        book.arena_bytes = 32 << 10;  // 32 KB per instrument; the engine falls back to the heap beyond it
    }
};

// Per (client, instrument) position built from the fills the OMSs accepted.
struct PositionLedger {
    Qty   position      = 0;
    Qty   bought        = 0;
    Qty   sold          = 0;
    Price buy_notional  = 0;
    Price sell_notional = 0;
    std::uint64_t fills = 0;
    Price pnl(Price mark) const { return sell_notional - buy_notional + position * mark; }
};

enum class ParentPhase : std::uint8_t { Active, Refused };

struct ParentResult {
    ParentSpec    spec;
    ParentPhase   phase        = ParentPhase::Active;
    RiskResult    registration = RiskResult::Pass;
    Qty           filled       = 0;
    Price         notional     = 0;
    std::uint64_t orders       = 0;
    std::uint64_t intents      = 0;
    std::uint64_t refusals     = 0;
    Price avg_px() const { return rounded_avg_price(notional, filled); }
};

// Where a shard sends risk requests. The decision comes back through DeskShard::on_decision:
// from inside check() (inline) or later, from the risk thread (threaded).
class RiskPort {
public:
    virtual ~RiskPort() = default;
    virtual void check(std::uint32_t slot, PairId pair, ParentId parent, const OrderIntent& intent,
                       const MarketState& m, bool stale, TimestampNs now, std::int64_t t0_ns) = 0;
    virtual void sync(PairId pair, ReservationId id, const Order& o) = 0;
};

struct InstrumentLoad {   // fairness accounting, per instrument
    std::uint64_t updates = 0;      // packets processed (owned instrument)
    std::uint64_t orders  = 0;
    std::int64_t  t2t_sum = 0;      // sum of tick-to-send, ns
    std::int64_t  t2t_max = 0;
    std::int64_t  delay_sum = 0;    // paced: sum of (start - scheduled), ns
    std::int64_t  delay_max = 0;
};

class DeskShard {
public:
    DeskShard(const InstrumentMaster& master, const DeskConfig& config, std::uint32_t shard, std::uint32_t shards);
    DeskShard(const DeskShard&) = delete;
    DeskShard& operator=(const DeskShard&) = delete;

    bool owns(InstrumentId id) const { return id >= 1 && (id - 1) % shards_ == shard_; }
    // Set-up: adds a parent on an owned instrument. `pair` and `risk_parent` come from AccountRisk.
    std::uint32_t add_parent(const ParentSpec& spec, PairId pair, ParentId risk_parent, RiskResult registration);
    void set_risk(RiskPort* port) { risk_ = port; }

    // One channel packet. t0_ns: when it was due (paced) or started (unpaced), for latency.
    void on_packet(const SymTick& m, std::int64_t t0_ns, std::int64_t start_ns);
    void on_decision(std::uint32_t slot, const AccountDecision& d, std::int64_t t0_ns);
    std::size_t pending() const { return pending_; }   // risk decisions not answered yet

    // Results (read after the run).
    std::size_t parents() const { return parents_.size(); }
    ParentResult result(std::uint32_t slot) const;
    const OMS& parent_oms(std::uint32_t slot) const { return parents_[slot]->oms; }
    const PositionLedger& ledger(PairId p) const { return ledger_[p - 1]; }
    const MultiFeedHandler& feed() const { return feed_; }
    const MatchingEngine* engine(InstrumentId id) const { return owns(id) ? engines_[local(id)].get() : nullptr; }
    const std::vector<std::int64_t>& t2t() const { return t2t_; }
    const std::vector<std::int64_t>& md_delay() const { return md_delay_; }
    const InstrumentLoad& load(InstrumentId id) const { return load_[id - 1]; }
    std::uint64_t packets() const { return packets_; }
    std::uint64_t lost() const { return lost_; }
    std::uint64_t unknown_instrument() const { return unknown_; }
    std::uint64_t orders_sent() const { return orders_; }
    std::uint64_t refusals(AccountResult r) const { return refusals_[static_cast<std::size_t>(r)]; }
    std::uint64_t latency_dropped() const { return t2t_dropped_; }

private:
    struct Parent {
        Parent(const ParentSpec& s, std::unique_ptr<ScheduleStrategy> st, MatchingEngine& engine)
            : spec(s), strategy(std::move(st)), gateway(engine), execution(oms, gateway) {}
        ParentSpec  spec;
        std::unique_ptr<ScheduleStrategy> strategy;
        OMS         oms;
        BookGateway gateway;     // its own session on the instrument's engine
        Execution   execution;   // after oms and gateway: refers to both
        PairId      pair = kNoPair;
        ParentId    risk_parent = 0;
        ParentPhase phase = ParentPhase::Active;
        RiskResult  registration = RiskResult::Pass;
        bool        waiting = false;       // a risk decision is outstanding
        OrderIntent intent;                // ...for this intent
        std::vector<ReservationId> reservations;  // [order id - 1]
        std::uint64_t intents = 0, refusals = 0;
    };
    std::size_t local(InstrumentId id) const { return (id - 1) / shards_; }
    void run_parent(std::uint32_t slot, const MarketState& m, bool usable, std::int64_t t0_ns);
    void drain(Parent& p);

    const InstrumentMaster& master_;
    DeskConfig     config_;
    std::uint32_t  shard_, shards_;
    RiskPort*      risk_ = nullptr;
    std::vector<std::unique_ptr<MatchingEngine>> engines_;   // owned instruments, by local index
    SymbolPublisher  publisher_;
    SnapshotService  snapshots_;
    MultiFeedHandler feed_;
    std::vector<std::unique_ptr<Parent>> parents_;
    std::vector<std::vector<std::uint32_t>> by_instrument_;  // [id - 1] -> parent slots
    std::vector<PositionLedger> ledger_;                     // [pair - 1]
    std::vector<ExecReport>     reports_;                    // reused
    std::vector<std::int64_t>   t2t_;                        // reserved: no allocation while recording
    std::vector<std::int64_t>   md_delay_;
    std::vector<InstrumentLoad> load_;
    std::size_t   pending_ = 0;
    std::uint64_t packets_ = 0, lost_ = 0, unknown_ = 0, orders_ = 0, t2t_dropped_ = 0;
    std::array<std::uint64_t, static_cast<std::size_t>(AccountResult::Count_)> refusals_{};
};

// ---------------------------------------------------------------- the desk

enum class DeskThreads : std::uint8_t { Single, Sharded };

struct DeskRunConfig {
    DeskThreads   threads   = DeskThreads::Single;
    std::uint32_t shards    = 1;          // sharded: shard threads (plus one risk thread)
    WaitPolicy    wait      = WaitPolicy::Yield;   // spin or yield (block is not offered here)
    std::vector<int> cpus;                // optional pinning: shard 0..K-1, then the risk thread
    bool          lockstep  = false;      // sharded: a shard waits for its decisions before the next packet
    std::uint64_t rate      = 0;          // packets per second of wall time (0 = as fast as possible)
    std::size_t   request_ring = 1'024;   // per shard, shard -> risk
};

struct QueueStats {
    std::size_t   capacity = 0;
    std::uint64_t high_water = 0;
    std::uint64_t full_events = 0;
    std::uint64_t pushes = 0;
};

struct DeskRunStats {
    std::int64_t  wall_ns = 0;
    ProcessCpu    cpu_start, cpu_end;
    std::uint64_t packets = 0;
    std::vector<QueueStats> requests, replies;    // per shard (sharded only)
    std::vector<std::int64_t> risk_queue_wait;    // shard enqueue -> risk thread dequeue, ns (sharded)
    std::vector<std::int64_t> reply_wait;         // risk enqueue -> shard dequeue, ns (sharded)
    struct Thread {
        std::string  name;
        int          cpu = -1;
        bool         pinned = false;
        std::int64_t cpu_ns = 0;
        std::int64_t wall_ns = 0;
    };
    std::vector<Thread> threads;                  // sharded: shard 0..K-1, then risk
};

class Desk {
public:
    Desk(const InstrumentMaster& master, DeskConfig config, RiskLimits symbol_limits, std::uint32_t shards = 1);
    Desk(const Desk&) = delete;
    Desk& operator=(const Desk&) = delete;

    ClientId add_account(std::string name, AccountLimits limits) { return risk_.add_account(std::move(name), limits); }
    // Set-up. Validates the client and instrument, registers the parent with risk, builds its
    // strategy and OMS on the shard that owns the instrument. Returns the parent index; a parent
    // risk refused is kept (phase Refused) so the result tables show it.
    std::uint32_t add_parent(const ParentSpec& spec, TimestampNs now = 0);
    std::size_t parents() const { return slots_.size(); }

    DeskRunStats run(const std::vector<SymTick>& stream, const DeskRunConfig& rc);

    ParentResult result(std::uint32_t parent) const;
    const OMS& parent_oms(std::uint32_t parent) const;
    const PositionLedger& ledger(ClientId c, InstrumentId i) const;
    const AccountRisk& risk() const { return risk_; }
    AccountRisk& risk() { return risk_; }
    const DeskShard& shard(std::uint32_t s) const { return *shards_[s]; }
    std::uint32_t shards() const { return static_cast<std::uint32_t>(shards_.size()); }
    const InstrumentMaster& master() const { return master_; }

    // Ledger == sum of the parents' OMS positions == pair risk positions, for every pair; account
    // totals == sum of pairs (AccountRisk::check_invariants); every OMS consistent.
    bool check_invariants(std::string* why = nullptr) const;

private:
    struct Slot {
        std::uint32_t shard = 0;
        std::uint32_t local = 0;
    };
    DeskRunStats run_single(const std::vector<SymTick>& stream, const DeskRunConfig& rc);
    DeskRunStats run_sharded(const std::vector<SymTick>& stream, const DeskRunConfig& rc);

    const InstrumentMaster& master_;
    DeskConfig  config_;
    AccountRisk risk_;
    std::vector<std::unique_ptr<DeskShard>> shards_;
    std::vector<Slot> slots_;
    PositionLedger empty_ledger_;
};

}  // namespace oms
