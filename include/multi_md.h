#pragma once

// Multi-instrument market data (upgrade Phase 6).
//
// Wire format: protocol version 2 of the market-data packet. It keeps version 1's header
// (magic, version, type) and adds the instrument id and a channel sequence number in front
// of the same 44-byte Tick. Version-1 decoders reject it on the version byte, and
// decode_md_v2 rejects version 1, so the two cannot be confused.
//
//   channel_seq : one counter for the whole multicast channel. A jump means packets were lost
//                 on the channel, but not *which instruments* they belonged to.
//   tick.seq    : one counter per instrument ("symbol sequence"). A jump tells the receiver
//                 exactly which instrument lost an update, so only that instrument has to recover;
//                 every other instrument on the channel keeps trading.
//
// Recovery is per instrument: on a symbol-sequence gap the handler marks that instrument
// RECOVERING (its MarketState.valid goes false, so risk refuses orders on it), asks the
// snapshot service for that instrument, and buffers its later updates in a bounded buffer.
// The snapshot is taken when it is requested and delivered later (configurable delay), so the
// updates that arrive meanwhile are newer than it: they are replayed on top. If the buffer
// overflows, or the snapshot does not join up with the buffer, the handler asks again, up to
// `max_attempts` times; after that the instrument is STALE until reset() is called.
//
// This is simulated, in-process recovery. The network recovery service of Phase 3 (TCP
// retransmit and snapshot) still serves the single-instrument feed only.

#include "instrument.h"
#include "md_protocol.h"
#include "types.h"

#include <cstdint>
#include <algorithm>
#include <cstring>
#include <optional>
#include <vector>

namespace oms {

constexpr std::uint8_t kMdVersionMulti = 2;

#pragma pack(push, 1)
struct MdPacketV2 {
    std::uint16_t magic       = kMdMagic;
    std::uint8_t  version     = kMdVersionMulti;
    MdType        type        = MdType::Tick;
    InstrumentId  instrument  = kNoInstrument;
    SeqNum        channel_seq = 0;
    Tick          tick{};     // tick.seq is the instrument's own sequence number
};
#pragma pack(pop)
static_assert(std::is_trivially_copyable_v<MdPacketV2>);
static_assert(sizeof(MdPacketV2) == 60, "wire size changed: update publisher and receiver together");

// One decoded update, as the desk handles it (not packed: aligned fields).
struct SymTick {
    SeqNum       channel_seq = 0;
    InstrumentId instrument  = kNoInstrument;
    Tick         tick{};
};

inline MdPacketV2 encode_md_v2(const SymTick& t) {
    MdPacketV2 p;
    p.instrument = t.instrument;
    p.channel_seq = t.channel_seq;
    p.tick = t.tick;
    return p;
}

// Validates size, magic, version and type. The instrument id is not checked here: that needs
// the instrument master and is the feed handler's job (an unknown id is counted, not fatal).
inline std::optional<SymTick> decode_md_v2(const void* data, std::size_t len) {
    if (len != sizeof(MdPacketV2)) return std::nullopt;
    MdPacketV2 p;
    std::memcpy(&p, data, sizeof p);
    if (p.magic != kMdMagic || p.version != kMdVersionMulti || p.type != MdType::Tick) return std::nullopt;
    SymTick t;
    t.instrument = p.instrument;
    t.channel_seq = p.channel_seq;
    t.tick = p.tick;
    return t;
}

// Deterministic loss injection: whether channel packet `channel_seq` is lost. A hash of
// (seed, seq), not a stream of random draws, so the same packets are lost however the
// channel is read (one reader or several shards) and whatever else is configured (cf. B7).
bool channel_drops(std::uint64_t seed, SeqNum channel_seq, std::uint32_t loss_ppm);

// What a recovery snapshot carries: the instrument's full state at one symbol sequence number.
struct SymSnapshot {
    InstrumentId instrument   = kNoInstrument;
    SeqNum       seq          = 0;      // the last update included
    TimestampNs  ts_ns        = 0;
    Price        bid          = 0;
    Price        ask          = 0;
    Price        last         = 0;
    Qty          cum_volume   = 0;
    Price        cum_notional = 0;
    bool         valid        = false;  // false: the publisher has no data for it yet
};

// Exchange side: the state the publisher has sent for each instrument, the source of snapshots.
class SymbolPublisher {
public:
    explicit SymbolPublisher(const InstrumentMaster& master) : state_(master.size()) {}
    void on_publish(const SymTick& t);              // every published update, lost or not
    SymSnapshot snapshot(InstrumentId id) const;    // invalid id or no data: valid = false
private:
    std::vector<SymSnapshot> state_;  // state_[id - 1]
};

class SnapshotRequester {
public:
    virtual ~SnapshotRequester() = default;
    virtual void request_snapshot(InstrumentId id) = 0;
};

// Simulated recovery service. A request takes the snapshot at once and delivers it after
// `delay` further channel packets (advance() is called once per packet). Never delivers from
// inside request_snapshot(), so the feed handler is not re-entered.
class MultiFeedHandler;
class SnapshotService final : public SnapshotRequester {
public:
    SnapshotService(const SymbolPublisher& publisher, std::uint64_t delay_packets)
        : publisher_(publisher), delay_(delay_packets) {}
    void request_snapshot(InstrumentId id) override;
    void advance() { ++now_; }
    void set_delay(std::uint64_t packets) { delay_ = packets; }  // later requests only
    std::size_t deliver(MultiFeedHandler& feed);  // hands over every due snapshot; returns how many
    std::size_t pending() const { return pending_.size(); }
    std::uint64_t requests() const { return requests_; }
private:
    struct Pending {
        std::uint64_t due = 0;
        SymSnapshot   snap;
    };
    const SymbolPublisher& publisher_;
    std::uint64_t        delay_;
    std::uint64_t        now_ = 0;
    std::uint64_t        requests_ = 0;
    std::vector<Pending> pending_;  // in request order; due times are non-decreasing
    std::size_t          head_ = 0;
};

enum class SymPhase : std::uint8_t { Unsubscribed, Waiting, Live, Recovering, Stale };
const char* to_string(SymPhase p);

enum class FeedOutcome : std::uint8_t {
    Applied,            // state updated, instrument usable: run its strategies
    Buffered,           // instrument is recovering: kept for replay after the snapshot
    Duplicate,          // symbol sequence already seen
    NotSubscribed,
    UnknownInstrument,  // id not in the instrument master: dropped and counted
    BadPrice,           // bid <= 0, ask < bid or last <= 0: dropped (sequence consumed)
    Dropped,            // instrument is STALE: updates are tracked but not applied
};

struct MultiFeedConfig {
    std::size_t   buffer_capacity = 256;  // updates buffered per instrument while recovering
    std::uint32_t max_attempts    = 3;    // snapshot requests per recovery before STALE
};

struct SymbolFeedStats {
    std::uint64_t applied      = 0;
    std::uint64_t gaps         = 0;   // symbol sequence numbers found missing
    std::uint64_t duplicates   = 0;
    std::uint64_t bad          = 0;
    std::uint64_t recoveries   = 0;   // recoveries started
    std::uint64_t recovered    = 0;   // ...completed (back to LIVE)
    std::uint64_t retries      = 0;   // extra snapshot requests (overflow, or another loss while recovering)
    std::uint64_t overflows    = 0;
    std::uint64_t stale_events = 0;   // recoveries that gave up
    std::uint64_t replayed     = 0;   // buffered updates applied after a snapshot
    std::uint64_t dropped      = 0;   // updates received while STALE
    std::uint64_t max_buffered = 0;
};

class MultiFeedHandler {
public:
    explicit MultiFeedHandler(const InstrumentMaster& master, MultiFeedConfig config = {},
                              SnapshotRequester* requester = nullptr);
    void set_requester(SnapshotRequester* r) { requester_ = r; }

    bool subscribe(InstrumentId id);   // false for an invalid id
    void unsubscribe(InstrumentId id);
    bool subscribed(InstrumentId id) const { return id >= 1 && id <= syms_.size() && syms_[id - 1].phase != SymPhase::Unsubscribed; }

    FeedOutcome on_tick(const SymTick& t);
    bool on_snapshot(const SymSnapshot& s);   // true if it completed a recovery
    bool reset(InstrumentId id);              // STALE -> RECOVERING (requests a new snapshot)

    // id must be valid (instrument master id); checked by the callers that take external input.
    const MarketState& state(InstrumentId id) const { return syms_[id - 1].state; }
    SymPhase phase(InstrumentId id) const { return syms_[id - 1].phase; }
    bool usable(InstrumentId id) const { return syms_[id - 1].phase == SymPhase::Live && syms_[id - 1].state.valid; }
    const SymbolFeedStats& stats(InstrumentId id) const { return syms_[id - 1].stats; }
    SymbolFeedStats totals() const;
    std::size_t count(SymPhase p) const;

    std::uint64_t channel_gaps() const { return channel_gaps_; }       // channel packets missing
    std::uint64_t channel_reordered() const { return channel_reordered_; }
    std::uint64_t unknown_instrument() const { return unknown_; }
    std::uint64_t not_subscribed() const { return not_subscribed_; }
    std::uint64_t unsolicited_snapshots() const { return unsolicited_; }
    std::size_t instruments() const { return syms_.size(); }

private:
    struct Sym {
        MarketState       state;
        SymPhase          phase = SymPhase::Unsubscribed;
        bool              seen = false;      // last_seq is meaningful
        bool              broken = false;    // overflow, or a hole: this snapshot cannot join up
        std::uint32_t     attempts = 0;
        std::vector<Tick> buffer;            // reserved to buffer_capacity at subscribe
        SymbolFeedStats   stats;
    };
    bool apply(Sym& s, const Tick& t);       // validation + state update; false if bad
    void start_recovery(InstrumentId id, Sym& s, const Tick& first);
    void request(InstrumentId id, Sym& s);

    MultiFeedConfig    config_;
    SnapshotRequester* requester_;
    std::vector<Sym>   syms_;  // syms_[id - 1]
    bool          seen_channel_ = false;
    SeqNum        last_channel_ = 0;
    std::uint64_t channel_gaps_ = 0;
    std::uint64_t channel_reordered_ = 0;
    std::uint64_t unknown_ = 0;
    std::uint64_t not_subscribed_ = 0;
    std::uint64_t unsolicited_ = 0;
};

}  // namespace oms
