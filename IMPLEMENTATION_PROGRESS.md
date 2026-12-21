# Implementation progress

Upgrade programme for the mini_oms simulator. The simulator replays historical data against a local exchange
process; it never connects to a real market. One phase at a time, and each phase ends with a report.

| phase | title | status | completed |
|---|---|---|---|
| 0 | Audit and verified baseline | **done** | 2026-12-19 |
| 1 | Limit order book and matching engine (shared book) | **done** | 2026-12-19 |
| 2 | Order lifecycle: states, cancel/replace, protocol v3 | **done** | 2026-12-19 |
| 3 | Market-data and order-session recovery, journal, protocol v4 | **done** | 2026-12-19 |
| 4 | Pre-trade risk engine: limits, reservations, kill switch, decision log | **done** | 2026-12-19 |
| 5 | Optional multithreaded pipeline: SPSC rings, wait policies, lockstep, metrics | **done** | 2026-12-19 |
| 6 | Multiple instruments, client accounts, simultaneous parents; sharding with central account risk | **done** | 2026-12-20 |
| 7 | POV, iceberg, passive; VWAP profiles; look-ahead guards; strategy comparison | **done** | 2026-12-20 |
| 8 | Transaction cost analysis: models, scenarios, walk-forward, paired statistics, reconciliation, charts | **done** | 2026-12-20 |
| 9 | Performance engineering: profiles, investigations, mapped journal, spin options, ASan+UBSan build | **done** | 2026-12-20 |
| final | Integration, validation and documentation: day-end invariants, cross-process reconciliation, full validation, B20 fixed, topic docs, interview guide | **done** | 2026-12-21 |
| later | proposed, see [docs/UPGRADE_ROADMAP.md](docs/UPGRADE_ROADMAP.md) | not assigned | – |

## Phase 0: audit and verified baseline (done)

**Problem.** Before changing the exchange model we need (a) an accurate map of the system, (b) numbers that later
phases can be compared against, measured under recorded conditions, and (c) a list of known defects, so that a
regression can be told apart from an existing bug.

**Delivered**
- [docs/architecture.md](docs/architecture.md):
  - component → file map, wire formats, tick-to-trade flow (in-process and two-process);
  - exact timing boundaries, order lifecycle, ownership tree, threading model, allocation patterns, determinism, build, test map.
- [docs/BASELINE.md](docs/BASELINE.md):
  - environment, build flags and workload;
  - tests in 3 build types, deterministic-replay proof with SHA-256;
  - latency (in-process ×3 builds, two-process), packet loss, late fills;
  - every README claim checked against measurement.
- [docs/UPGRADE_ROADMAP.md](docs/UPGRADE_ROADMAP.md): 8 code bugs (B1–B8: 1 reproduced, 7 confirmed by reading the code), 2 documentation
  defects (B9–B10, fixed), 5 plausible issues, 1 modelling issue, technical debt, phase plan, constraints for Phase 1.
- `tools/run_baseline.sh` + `tools/baseline_summary.py`: one-command reproducible baseline → `results/baseline/`.
- `results/baseline/`: raw outputs of every run, `SHA256SUMS` for the deterministic outputs, `summary.md`.
- `results/analysis.md`: new hand-maintained "Benchmark measurements" section. `tools/analyze.py` now keeps it when
  it regenerates the file (it used to overwrite the whole file).
- README / INTERVIEW: corrected claims that measurement disproved (B9, B10); Phase 0 interview notes added.

**No C++ source was changed.** All findings are recorded, not fixed (Phase 0 rule: no new features).

**Test results (2026-12-19)**
- ctest: 15/15 passed in Debug, RelWithDebInfo and Release; 0 compiler warnings in each.
- `tools/analyze.py`: all recomputed benchmarks match the C++ run (exit 0).
- File-mode outputs are byte-identical over 6 runs (2 × 3 build types) and equal to `results/phase3.txt`.

**Key measurements** (details in [docs/BASELINE.md](docs/BASELINE.md))

| metric | value |
|---|---|
| in-process tick-to-trade p50 / p99 (RelWithDebInfo, median of 5) | 181 / 921 ns |
| same, Release / Debug p50 | 170 / 531 ns |
| two-process tick-to-trade p50 / p99 at 10k ticks/s | 40.6 / 108 µs |
| TCP send p50 | 22.7 µs |
| lost ticks at 5% loss per line: one line / A+B | 125–137 / 3–8 of 2,625 |
| late fills at 10k ticks/s | 30–46% of 858 (5 runs) |

**Architectural decisions**
- **Baseline runs in a scratch directory** with a symlink to `data/`, so programs see the same relative paths
  (outputs compare byte for byte) and the committed `results/` is never overwritten.
- **Timing statistics are the median across runs**, with p99 and max shown as ranges, because single-run maxima on a WSL2 laptop are noise.
- **Determinism is locked by SHA-256** of stdout and fill CSVs. Phase 1's regression mode must reproduce these hashes.
- **Documentation follows the code.** Where the README's description of a timed interval disagreed with
  `pipeline.cpp`, the docs were corrected; the code was not changed.

**Limitations of the baseline**
- Laptop + WSL2 VM, 4 shared vCPUs, no core pinning or frequency control. Absolute latencies are not representative of
  production hardware; use them only for before/after comparison on this machine.
- Network results (late fills, loss timing) depend on scheduling and vary run to run. Compare ranges.
- Single symbol, 7 days of 1-minute bars with a synthetic spread.

## Phase 1: limit order book and matching engine (done)

**Problem.** The exchange gave unlimited liquidity at the touch: every order filled in full at one price, sessions never
interacted, and nothing could partially fill, rest with priority, or be cancelled. Execution cost could not depend on
size or on liquidity.

**Assessment of the previous implementation.** `ExchangeSim` stored resting limits in a `std::vector` scanned on
every tick (O(R)), had no id index, no cancel, no time-in-force, no partial fills. It accepted duplicate ids (B2) and
traded on unvalidated ticks (B1). There was one engine per TCP session.

**Design** (details and the data-structure comparison: [docs/architecture.md §13](docs/architecture.md))
- `OrderBook` (`order_book.h`):
  - price levels in `std::pmr::map` (bids descending, asks ascending);
  - a FIFO per level as an intrusive doubly linked list through a preallocated slot vector;
  - generational order ids (O(1) lookup and cancel, stale ids detected).
- `MatchingEngine` (`matching_engine.h`):
  - **one shared book for all sessions** (the user's decision);
  - validation with reject reasons, market/limit, DAY/IOC/FOK;
  - multi-level sweeps at the maker's price, partial fills;
  - IOC/market remainders and an unfillable FOK cancelled with reasons;
  - DAY orders expire at the trading-day change;
  - self-trade prevention (cancel resting); session close cancels that session's orders;
  - checked arithmetic (worst-case notional must fit in `int64`).
- Synthetic depth, a model rather than data:
  - replaced on every tick, `depth_levels` levels per side from the tick's bid/ask, each `max(depth_min_qty, volume × depth_bps / 10⁴)`;
  - submitted through the matcher, so a participant's resting limit that the market moved through fills at its own price.
- `--fill-model touch|book` on both programs (default book); `touch` is the unchanged `ExchangeSim`.
- Protocol v2: `tif` on NewOrder (31 B), `leaves_qty` + `reason` on ExecReport (46 B); new ExecType/OrderStatus CANCELLED.
- OMS: CANCELLED releases exactly the open remainder (otherwise it is an anomaly).

**Decisions and trade-offs**
- **`std::map` over a flat price ladder.** It is correct for any price path, with stable nodes, and L is small (~10
  levels). The cost is an O(log L) insert and pointer chasing. A ladder is the next step if the benchmark says so.
- **Generational slot ids over `unordered_map<id, Order*>`**: no hashing on cancel; ABA-safe.
- **`std::pmr` pool over a preallocated arena** for map nodes and the client-id index: no `operator new` in steady state.
- **First mover per tick drawn from a hash of the tick seq** (`AlgoSession::on_tick`). Within one process TWAP and VWAP
  compete for the same depth. A fixed order let TWAP take all of a thin book; plain alternation aliases with
  even-length buckets. A test fails with the old fixed order.
- **B2 fixed only in book mode.** The touch mode keeps the old behaviour so the baseline stays byte-identical.
- **Pre-faulting (`prefault.h`)**: found by the regression comparison (below), applied to the OMS, pipeline and book buffers.

**Fixes made along the way** (each with a test)
- B1 (both models): stale/duplicate/bad-price ticks are ignored by the exchange.
- B2 (book): duplicate client ids are rejected.
- The fill log was sized at one fill per order; partial fills overflowed it and allocated on the hot path (`hot_path` caught it).
- A day with zero fills printed −10,000 bp and was averaged in. It is now reported as "no fills" and excluded, and the CSV leaves the cost empty.
- `analyze.py` assumed one fill per order; `baseline_summary.py` assumed fixed order counts (462/396).
- **Latency regression:** adding `tif` grew `Order` 56 → 64 B, so the 64th order of a day hit a fresh page (page fault
  ~2 µs). Touch p99 tripled. A back-to-back comparison against the Phase 0 commit confirmed it was code, not machine
  drift; per-sample dumps showed deterministic indices. `resize()+clear()` turned out not to fix it for the book's
  slots. The volatile per-page write in `prefault()` does: 0 faults in a `getrusage` test.

**Tests** (17 suites, all pass in Debug / RelWithDebInfo / Release, 0 warnings)
- New `order_book` (13 tests, incl. a 20,000-step randomised comparison with a naive reference book).
- New `matching_engine` (17 tests): market order at one level / several levels, partial fill from insufficient
  liquidity, resting limit, price-time priority, cancel of a resting order, duplicate id, invalid price and quantity,
  deterministic replay. Also IOC, FOK, DAY expiry, session close, self-trade, synthetic depth, bad/stale ticks, checked
  arithmetic, and Pipeline + BookGateway partial fills completing a schedule.
- Extended:
  - `oms`: cancel transitions and anomalies;
  - `order_protocol`: v2 fields, bad enums;
  - `tcp`: two sessions trading on the shared book, disconnect cancels resting orders, TCP == in-process for both models;
  - `session`: fair competition on a shared book, a day with no fills;
  - `hot_path`: zero allocations with two pipelines on one book; `prefault()` leaves 0 page faults.

**Measurements** ([results/analysis.md](results/analysis.md), raw in `results/phase1/`)

| metric | Phase 0 | Phase 1 touch | Phase 1 book |
|---|---:|---:|---:|
| in-process tick-to-trade p50 / p99, RelWithDebInfo (ns) | 181 / 921 | 151 / 271 | 691 / 1,113 |
| two-process tick-to-trade p50 / p99 at 10k/s (µs) | 40.6 / 108 | 33.0 / 94 | 32.2 / 82 |
| late fills at 10k/s (5 runs) | 30–46% | 22–29% | 20–29% |
| TWAP / VWAP cost vs VWAP, 6 days (bp) | −3.25 / −2.92 | identical (checksums) | −3.20 / −2.86 |
| per-tick cost with 100,000 resting limits (ns) | 739,216 (ExchangeSim) | same | 551 |
| `OrderBook` add / cancel / match (Release, ns/op) | – | – | 40 / 94–125 / 116 |

**Limitations** (simulated behaviour, not exchange behaviour)
- Synthetic depth is invented (not calibrated to NSE data) and is replaced every tick, so there is no persistent impact.
- Passive orders have no queue position against the real queue and fill only when the bid/ask moves through them
  (no trade-through volume model).
- No client cancel/replace message on the wire yet (the engine has `cancel_order`). The STP policy is cancel-resting only.
- One symbol. No auctions, price bands, circuit breakers, lot sizes or any other NSE rule.
- In-process, the book's per-tick depth rebuild is ~0.5 µs on the tick-to-trade path (p50 151 → 691 ns).
- Two-process book results can differ from in-process because order *arrival* at the exchange depends on timing.
- Default-depth results are within 0.06 bp of touch at the current order size. The model binds only with thinner depth or larger orders.

## Phase 2: order lifecycle management (done)

Note on sequencing: the Phase 3 specification (recovery) arrived first, then the Phase 2 specification. Phase 3 builds
on the lifecycle (UNCERTAIN orders, exec ids, cancel-reject), so Phase 2 was done first and Phase 3 is not started.

**Problem.** The OMS knew NEW → ACKED → (PARTIALLY_)FILLED / CANCELLED / REJECTED, and nothing could change or cancel
an order from the client side. Reports carried no exchange order id, no exec id and no cumulative quantity, so a
duplicate report would be counted twice and a missed one could not be detected. A cancel could not be requested, so
there was no rule for a cancel racing a fill, and the risk reservation was not modelled per order.

**Assessment of the previous implementation.** `OMS` held per-order `filled_qty` and recomputed open quantity from
fills; the protocol (v2) had only NewOrder and ExecReport; `MatchingEngine::cancel_order` existed but returned `false`
silently for an order that was not resting, and was not reachable over TCP; `ExchangeSim` had no cancel at all. The
round-trip latency sample was taken on every non-FILL report (an IOC remainder's CANCELLED counted as a second
sample). The strategy measured progress as `position + open`, which is only right for a one-sided book.

**Design** (state diagram, race table and reservation rules: [docs/architecture.md §5](docs/architecture.md))
- `OrderStatus` (nine states): PENDING_NEW, WORKING, PARTIALLY_FILLED, FILLED, PENDING_CANCEL, CANCELLED,
  PENDING_REPLACE, REJECTED, UNCERTAIN. `ExecType` adds REPLACED and CANCEL_REJECT; `ExecReason` adds
  `TooLateToCancel`, `UnknownOrder`, `InvalidReplace`.
- `Order`: `cum_qty`, exact `cum_notional`, `leaves()`, `exch_order_id`, `last_exec_id`, `pending_qty/px`, `reserved`.
  `rounded_avg_price()` rounds half up, once, for display.
- OMS: `request_cancel`, `request_replace` (one outstanding request per order), `on_exec_report` with a full
  transition table, `mark_all_uncertain`, `check_invariants`. Every state change goes through `refresh_reservation`,
  which keeps `open_*_qty` equal to the sum of per-order reservations.
- Protocol v3 (`order_protocol.h`): CancelRequest 12 B, ReplaceRequest 28 B, ExecReport 46 → 86 B, CancelReject 38 B;
  `append_report` encodes either report type. Any other version is a protocol error (documented migration, §3).
- Exchange: `MatchingEngine` keeps a `ClientOrder` record per client id (exchange id, terms, cum, resting handle);
  exchange-wide exec id and exchange order id counters; `cancel_order` / `replace_order` with CANCEL_REJECT;
  `OrderBook::reduce` (O(1), keeps priority) for same-price quantity decreases; price change or increase re-queues
  and may trade. `ExchangeSim` (touch) gets the same messages on resting limits.
- `OrderGateway` gains `cancel_order`, `replace_order`, `reserve`, `connected`; implemented by `ExchangeSim`,
  `BookGateway`, `TcpOrderGateway`; `OrderServer` decodes the new requests.
- Pipeline: `cancel(id)`, `replace(id, qty, px)` with `RiskGate::check_replace` (position limit on the increase
  only; a risk-neutral replace passes even with the kill switch tripped); a lost order connection marks live orders
  UNCERTAIN and stops sending. Round-trip latency is sampled on ACK/REJECT only.
- Strategy progress: `filled + reserved` on its own side.

**Decisions and trade-offs**
- **The order's own client id identifies a cancel/replace request** (FIX uses a new ClOrdID + OrigClOrdID). Simpler
  and enough with one outstanding request per order; it cannot pipeline requests. Documented in INTERVIEW.md.
- **Increasing exec ids → duplicate detection is one compare per report** and needs no set. It relies on the exchange
  emitting a session's reports in exec-id order, which both engines do. A Phase 3 replay must preserve it.
- **Reserve the worst case while a request is pending** (keep on cancel; max(old, new) on replace). Risk is
  conservative for one round trip instead of briefly wrong.
- **A FILL whose cum disagrees makes the order UNCERTAIN instead of "fixing" it.** Without an order-status request
  there is no correct fix; Phase 3 adds reconciliation.
- **Replace priority rule**: same price and quantity down keeps priority, anything else re-queues (common practice;
  simulated, not taken from any exchange's rulebook).
- **Touch mode stays byte-identical**: the new behaviour is only reachable through cancel/replace, which no strategy
  sends. Duplicate ids are still accepted there on purpose (B2 regression mode).

**Tests** (18 suites, all pass in Debug / RelWithDebInfo / Release, 0 warnings)
- New `order_lifecycle` (19 tests): multiple partial fills and rounding; pending cancel keeps its reservation and
  takes fills; filled before the cancel completes (late reject); rejected replace keeps old terms; replace down/up
  reservations; duplicate and unknown reports; duplicate-submission reject; six illegal transitions leave state
  unchanged; UNCERTAIN from a cum mismatch and from disconnect, and its resolution; engine cancel and both
  cancel-reject reasons; unique increasing exec ids; replace keeps vs loses time priority; marketable replace trades;
  invalid replaces (below cum, off tick, too late); touch cancel/replace; over real TCP: fill racing a cancel (touch,
  book full fill, book partial fill then cancel) and a replace round trip; `Pipeline::replace` risk check;
  disconnect → UNCERTAIN and nothing sent; a 3,000-step seeded random workload (two participants, synthetic depth,
  new/cancel/replace/stray cancels) with `check_invariants` after every step, no duplicates or unexpected anomalies,
  and engine/OMS agreement on traded quantity.
- Extended `order_protocol`: v3 round trips, CancelReject response-to and reasons, wrong message type, v2 peer refused.
- Updated `oms` and `strategy` for the renamed states and `filled + reserved` progress. `hot_path` (zero allocations)
  passes unchanged.
- Regression: touch outputs match the Phase 0 checksums; book outputs match the Phase 1 checksums (all six files).

**Measurements** ([results/analysis.md](results/analysis.md), raw in `results/phase2/`). Taken on battery power with
background load; the Phase 1 binary was ~1.7× slower today than in its own run, so the comparison is a **paired A/B**
against the Phase 1 commit (`tools/paired_latency.sh`), not against the Phase 1 tables.

| metric (paired, same conditions) | Phase 1 (`7b796ab`) | Phase 2 | ratio |
|---|---:|---:|---:|
| in-process tick-to-trade p50 / p99, touch (ns, 8 pairs) | 260 / 431 | 301 / 592 | 1.16 / 1.33 |
| in-process tick-to-trade p50 / p99, book (ns, 8 pairs) | 1,202 / 2,766 | 1,242 / 2,786 | 1.03 / 0.99 |
| `MatchingEngine::add_order` p50 / p99 (ns, bench, 3 pairs) | 531 / 1,673 | 952 / 6,393 | 1.8 / 3.8 |
| engine cancel / replace (keeps priority) / replace (re-queued) p50 (ns) | – | 972 / 751 / 1,022 | new |
| `OrderBook::reduce` p50 (ns) | – | 290 | new |
| `ExecReport` wire / in memory (bytes) | 46 / 56 | 86 / 104 | |
| `Order` in memory (bytes) | 64 | 112 | |
| TWAP/VWAP results, packet loss | – | identical (checksums) | |

**Limitations** (simulated behaviour, not exchange behaviour)
- No reconnect, order-status request or replay: an UNCERTAIN order stays uncertain unless a later report agrees with
  the OMS's cum qty. A send that fails before the disconnect is noticed still throws (B4, Phase 3).
- One outstanding request per order, identified by the order's own id (no ClOrdID chaining, no request pipelining).
- Replace changes quantity and price only (not side, type or time in force); market orders cannot be replaced.
- The exchange's client index is per trading day; ids are not deduplicated across reconnects (Phase 3).
- The touch model still accepts duplicate client ids (kept as the byte-identical regression mode).
- No strategy uses cancel/replace yet; the paths are exercised by tests, not by the TWAP/VWAP runs.
- `add_order` costs more at benchmark scale (300,000 cold client records): see Measurements. Possible fix, not done:
  derive the maker's cum (`order qty − leaves`) and exchange id from the book entry so a maker fill touches no record.
- Not FIX: the concepts follow FIX (ClOrdID, OrderID, ExecID, CumQty, LeavesQty, OrderCancelReject); the encoding,
  messages and session layer do not, and no compliance is claimed.

## Phase 3: market-data and order-session recovery (done)

**Problem.** Every failure was terminal or silent. A lost UDP packet on both lines was skipped after 10 ms and its
data was gone; nothing could ask for it again. A dropped order connection made every live order UNCERTAIN for the
rest of the day (or, if the send itself failed, threw out of the event loop: B4). The exchange could block for 5 s on
one slow client (B5) and could exit while a client was between sessions (B6). A restarted trading process knew
nothing about its orders. TCP's reliability ends with the connection, and nothing above it carried identity,
ordering or "did this happen?" across connections or restarts.

**Assessment of the previous implementation.** Reusable: exec ids that only increase (Phase 2) gave a natural replay
key; UNCERTAIN and `apply_uncertain` already defined how to adopt the exchange's view of an order; the arbiter's
`std::map` of held ticks was a ready recovery buffer; the single-threaded `poll` loops could take more sockets. Not
reusable: `TcpSocket::send_all` (blocking), the exchange's per-connection `Session` (state died with the socket), the
arbiter's "give up after 10 ms" (no way to wait for a retransmission), the gateway's `connected()` (no notion of
reconnecting).

**Design** (state machines and the TCP-vs-application argument: [docs/architecture.md §14](docs/architecture.md))
- Protocol v4 (`order_protocol.h`): Logon {session_key, last_exec_id, heartbeat_ms}, LogonAck {NEW / RESUMED /
  UNKNOWN_SESSION, instance_id, replayed}, Heartbeat, StatusRequest; ExecReport of type STATUS (reason NOT_RECEIVED).
  A client that does not log on is an anonymous v3-style session.
- `BufferedConn` (`tcp.h`): non-blocking writes with a bounded queue, partial writes, EINTR retry, EAGAIN → POLLOUT,
  slow-consumer drop; `IoOps` lets tests script the kernel's answers.
- Exchange `OrderServer`: sessions (`SessionRec`) separate from connections (`Conn`); per-session report log replayed
  after `last_exec_id`; ClOrdID dedup (bitmap below 4M, hash set above); STATUS answers from the engine
  (`MatchingEngine::order_status`, `ExchangeSim::order_status` with history); heartbeats and dead-peer detection;
  connection take-over; cancel-on-disconnect into the log; `drop_connections()` fault injection.
- Client `TcpOrderGateway` session mode: Down / LoggingOn / Up / Failed, bounded exponential backoff, liveness from
  heartbeats, `link()` {state, epoch, resumed}, `request_status`, never resends.
- `Pipeline` link phases Live / Outage / Reconciling / Failed; reconciliation = replay, then STATUS for whatever is
  still UNCERTAIN; halts (Failed) when the session cannot be resumed or an order stays uncertain.
- `OrderJournal` (`journal.h`): write-ahead records (NewOrder, Cancel, Replace, Report, Uncertain) with CRC-32 and a
  torn-tail rule; `replay_journal` rebuilds the OMS; `Pipeline::restore` + resume point = restart path.
- Market data: arbiter Hold policy, per-tick hard wait bound and seq sanity window (B8); `FeedRecovery`
  (Live / Retransmitting / Snapshotting / Stale); `MdRecoveryServer` (ring of the last N ticks, retransmit and
  snapshot over TCP) in the exchange; `MdRecoveryClient` in `MdReceiver`'s loop; stale → `FeedHandler` invalid → no
  trading; tail recovery after EndOfSession. UDP multicast for both lines (`--mcast-*`).
- Programs: exchange `--recovery-port` (default 31002), `--retransmit-window`, `--mcast-*`, `--cancel-on-disconnect`,
  `--drop-orders-at`, B6 linger fix; mini_oms `--recovery-port`, `--mcast-*`, `--order-session`, `--heartbeat-ms`,
  `--journal`, `--replay-journal`, and an `order links` summary line.

**Decisions and trade-offs**
- **Replay keyed on exec ids, not a new message sequence number.** Exec ids already order a session's reports; a
  second numbering would have to be kept consistent with it. Cost: non-report messages (heartbeats, LogonAck) are not
  replayable, which they don't need to be.
- **Never resend; ask instead.** A blind resend after a reconnect is how orders get duplicated. The exchange dedups
  anyway (defence in depth), but the client never relies on it.
- **Halt rather than guess** when the exchange restarted (instance id changed / UNKNOWN_SESSION) or a STATUS answer
  contradicts the OMS. Automatic resubmission or assumption could double a position.
- **Write-ahead journal, fsync off by default.** Survives the process crash tested here; power-loss durability costs
  ~2.5 ms per record on this disk, which would dominate tick-to-trade. Group commit is the usual answer; not done.
- **The MD recovery waits for the other line first** (`ab_wait` 10 ms): most single-line losses are filled by A/B for
  free. The price is latency on every hole.
- **A snapshot older than the missing data is refused** (Stale, retried at a bounded rate). Found the hard way (B12).
- **Recovery off by default on the trading side** (`--recovery-port 0`): without it the receiver behaves exactly as
  in Phase 2, so the earlier two-process measurements stay comparable.

**Tests** (21 suites, all pass in Debug / RelWithDebInfo / Release, 0 warnings)
- New `session_recovery` (17 tests), `journal` (6), `md_recovery` (17): every scenario of the assignment. Names and
  what each proves: [docs/architecture.md §12](docs/architecture.md). In every one the exchange's order and fill counts
  equal the OMS's, and duplicate reports are counted, not applied.
- Extended `order_protocol` (v4 round trips, bad LogonAck status, v3 peer refused); `test_udp` updated for the new
  multicast field.
- Two-process (results in `results/phase3/net/`): A/B 5% loss on both lines with recovery, 3 seeds → lost 0 (3–8
  without recovery); single line 5% loss → 131 ticks recovered, lost 0; line A dead → no recovery needed; multicast
  A/B with loss → lost 0; journal on → replays to an OMS with invariants holding; fault injection (all order
  connections cut at 3 ticks of the replay) → 6 outages, 6 reconciled, 0 halted, every day 5000/5000, exchange orders = OMS
  orders, 0 duplicate ids; the anonymous protocol with one cut stops that day's pipelines: 151 and 164 of 5000 filled. In all 18
  runs exchange orders = mini_oms orders and duplicate ids = 0 (fill reports = orders except the book run: 1,010 for 831).
- Regression: touch outputs match the Phase 0 checksums, book outputs match Phase 1 (all six files each).

**Measurements** ([results/analysis.md](results/analysis.md), raw in `results/phase3/`). Machine under background
load (WSL load average 3–5 on 4 vCPUs); comparisons are paired.

| metric | before (Phase 2 `d4cadde`) | Phase 3 |
|---|---:|---:|
| in-process tick-to-trade p50 / p99, touch (ns, 8 pairs, paired median) | 176 / 346 | 176 / 326 |
| in-process tick-to-trade p50 / p99, book (ns, 8 pairs) | 712 / 1,358 | 746 / 1,363 (paired Δp50 +15 ns, noise ±60) |
| two-process tick-to-trade p50 at 10k ticks/s (µs, 4 pairs, anonymous vs logon+heartbeat) | 34.3 | 35.8 (per-pair Δ −4.8 … +6.5) |
| arbiter cost per packet, A/B no loss (ns) | 4.8–5.5 (Skip) | 5.5–6.2 (Hold + recovery) |
| A/B 5%+5% loss: ticks lost (two-process, 3 seeds) | 3–8 | 0 |
| MD recovery round trip over TCP, 1–100 ticks / snapshot (µs, p50 / p99) | – | ~100 / 0.3–0.5 ms |
| link cut → pipeline Live, nothing to reconcile (µs, p50 / p99) | never (halted) | 76–81 / 148–216 |
| reconnect + STATUS for 1 / 10 / 100 orders (µs, p50) | – | 92 / 170–171 / 310–330 |
| journal append, fsync none (ext4) p50 / p99 | – | 1.0–1.1 / 4.1–4.6 µs |
| journal append, fsync always (ext4) p50 / p99 | – | 2.45–2.61 / 4.49–5.35 ms |
| journal append on `/mnt/c` (9p), fsync none p50 | – | 0.5 ms |

**Limitations** (simulated behaviour, not exchange behaviour)
- Recovery restores data, not timing: a recovered tick is acted on after the exchange has moved on, so with loss the
  two-process results are not identical to in-process (late fills), even at 50 ticks/s. At 500 ticks/s recovery
  had as many or more late fills than skipping; at 50 ticks/s far fewer (2 vs 25).
- Snapshot = latest top-of-book tick; the volume of unrecovered ticks is lost (VWAP profiles and market VWAP lose it).
- One recovery server, one connection, no authentication, no rate limiting on the server side; the retransmit window
  is a fixed ring.
- The exchange's session state is in memory: an exchange restart loses it (by design here: the client halts). No
  exchange-side journal, no failover.
- Heartbeats are application-level only; no TCP keepalive tuning. Reconnect target is fixed (no backup gateway).
- The journal does not store risk state (kill switch restarts untripped) and is never rotated or compacted;
  `mini_oms --journal` starts each file afresh, and only the tests exercise the restore path. Torn tail vs mid-file
  corruption cannot be told apart: replay stops at the first bad record and reports how many bytes it skipped.
- B7 (one RNG for both lines) is still open. Not FIX, not NSE/BSE recovery protocols; no compliance is claimed.

## Phase 4: pre-trade risk engine (done)

**Problem.** The Phase 3 `RiskGate` checked one order's quantity, its notional and the worst-case position, with a
latched kill switch on P&L. There was no gross exposure, no limit on live orders or order rate, no price collar,
no stale-data check, no parent-order cap, and the kill switch was lost on restart. Reservations were implicit (the
OMS's open quantity), so risk could not be shared between strategies, and nothing recorded *why* an order was
refused. A sell limit was valued at its limit price, so a Rs 0.01 sell of 1,000 shares passed as Rs 10 (B3).

**Assessment of the previous implementation.** Reusable: Phase 2's OMS already holds each order's reservation
through PENDING_CANCEL, PENDING_REPLACE (max of old and new) and UNCERTAIN, and drops duplicate reports by ExecID;
the pipeline is single-threaded, so one call is already atomic; checks 1–3 (kill switch, invalid order, market)
and their order define the existing reject counters. Not reusable: `RiskGate` read the OMS's open quantities
directly (one pipeline = one account), had no structured reasons and no checked arithmetic.

**Design** (diagram, check order, reservation table: [docs/architecture.md §15](docs/architecture.md))
- `RiskEngine` = one account. `check_and_reserve(intent, parent, market, stale, now)` runs every limit and creates
  the reservation in the same call, before Execution sends. It returns a reason code, never throws on the trading
  path.
- Risk does not parse reports. After the OMS applies each report, `sync(reservation, order)` takes the OMS's view of
  the order (cum qty, cum notional, reserved, terminal) and applies only the difference: idempotent, so duplicate
  and late reports change nothing, and the two can never disagree about the lifecycle.
- Limits: child qty, child notional, parent qty (per parent: filled + working + this ≤ parent), max long, max short
  (worst case with every working order on that side filled), gross notional, live orders, approvals per window
  (market clock), price collar against the last trade, stale data (feed flag or tick age), loss and drawdown kill
  switch. Every product and sum is checked (`checked.h`); overflow refuses with `Overflow`.
- Valuation: market orders at the touch, buy limits at the limit, sell limits at max(limit, bid) (B3), replaces at
  max(old, new).
- Kill switch latches; reset needs a reason and re-trips if the limit is still breached; `--risk-state` persists it
  (atomic rename + fsync), fails closed on an unreadable file.
- Decision log: 64-byte records in a ring allocated up front; CSV written at day end (`--risk-log`).
- `ConcurrentRiskEngine`: one mutex for multi-threaded callers; `Pipeline(strategy, RiskEngine&, gateway)` for a
  shared account in one thread.

**Decisions and trade-offs**
- **Follow the OMS, do not duplicate it.** A second state machine in risk would be a second chance to disagree with
  the OMS about a report. The invariant (risk reserved = OMS open quantity per side) is checked in the tests.
- **Mutex, not atomics, for threads.** One decision reads ~8 values and writes ~6 (§15). A lock costs ~150 ns
  uncontended here; contention costs far more (p99 2.3–5 µs at 2–4 threads), which is why the usual low-latency
  design is a single writer, as the programs here already are.
- **Per-pipeline accounts by default.** Keeps every earlier output byte-identical; a shared account is one
  constructor away and tested.
- **Rate limit on the market clock.** Deterministic replay; a wall-clock limiter would make replay results depend
  on machine speed.
- **Check order kept for checks 1–3.** So the reject counters of earlier runs reproduce exactly.
- **Gross = |position| × last + working notional.** Pre-trade only: a later move in the mark can take an account over
  without any order.
- **Not adopted:** prefetching the next reservation and log slots (−9 ns at p50, within noise).

**Tests** (21 suites, all pass in Debug / RelWithDebInfo / Release, 0 warnings; `test_risk` 5/5 runs; a
ThreadSanitizer build of `test_risk` 3/3 clean, TSAN verified active by a planted race)
- `test_risk` rewritten: 25 tests. Boundaries of every limit (at the limit passes, one over fails); invalid and
  stale data; B3; overflow; rate window; parent limits; a strategy that forgets its working orders on a delayed
  link over-buys without the parent check and buys exactly its 1,000-share parent with it; reservations through
  partial fills, pending cancel racing a fill, fill before the cancel completes, reject, UNCERTAIN, NOT_RECEIVED,
  duplicate reports, replace, restore; kill switch latch, reset, re-trip, drawdown, persistence, corrupt file; log;
  the atomic counter-example (deterministic interleaving); 4 threads × 20,000 steps on `ConcurrentRiskEngine` within
  every limit; two pipelines sharing one 5,000-share account (each allowed 3,000) end at 5,000.
- Other suites changed mechanically (`max_position` → `max_long_qty`/`max_short_qty`, `PositionLimit` → `LongLimit`).
- Regression: touch outputs match the Phase 0 checksums, book outputs match Phase 1 (all six files each). The
  periodic run still shows 33 passed, 19 kill switch, tripped 2026-12-16 12:34.
- CLI (`results/phase4/cli/`): risk log of a full run has 871 rows (858 passes + 13 parent registrations); tight
  limits (`--collar-bps 0`, `--max-open-orders 0`, `--max-orders-per-sec 0`) refuse everything (0/5000 filled);
  persistence: a loss trip survives into the next run (all 52 intents refused), an empty reset reason is refused
  (exit 1), a reset restores the first run's output exactly, a manual trip works, a corrupt state file fails closed.
- Two-process fault runs (rate 500, cuts at 400 / 1,200 / 2,000, touch and book): every day 5000/5000, 6 outages
  reconciled, 0 risk refusals, 25–27 intents held per outage, exchange orders = OMS orders = risk-log passes.

**Found and fixed:** B13 (Phase 3): intents held while the link was down were reported as risk rejects (25–26 a
day in fault runs). Now counted separately. Also an empty `--reset-kill-switch` reason that started a trading run.

**Measurements** ([results/analysis.md](results/analysis.md), raw in `results/phase4/`). Battery power, Docker
running, high load average: comparisons are paired, absolute numbers are not.

| metric | Phase 3 (`f3406ac`) | Phase 4 |
|---|---:|---:|
| risk stage p50 / p99, touch (ns, 8 pairs, medians) | 40 / 70 | 111 / 286 |
| risk stage p50 / p99, book (ns, 8 pairs) | 40 / 75 | 120 / 616 |
| in-process tick-to-trade p50 / p99, touch (ns) | 311 / 762 | 391 / 872 (paired Δp50 +75, range +20 … +151) |
| in-process tick-to-trade p50, book (ns) | 1,242 | 1,323 (Δ +81; p99 too noisy to compare) |
| risk call alone, `bench_risk` Release p50 / p99 (ns) | 40 / 51 (RiskGate) | 100–110 / 150–160 |
| sync after a fill, p50 (ns) | – | 60 |
| `ConcurrentRiskEngine`, 1 / 2 / 4 threads, p99 per op pair (ns) | – | 200–251 / 270–2,265 / 2,435–5,080 |
| atomic check-then-act, 4 threads: approvals over the limit | – | 9,967 / 1,225 / 0 in 3 runs |
| TWAP/VWAP results | – | identical (checksums) |

**Limitations** (simulated controls, not an exchange's or SEBI's)
- One account per pipeline by default; a shared account exists only in tests and through the constructor.
- The persisted kill switch is read when a pipeline starts: a trip in one pipeline does not stop another already
  running that day (they have separate engines).
- The kill switch blocks new orders; it does not cancel working ones.
- Market orders are valued at the touch; a sweep through the book can fill worse than the reservation.
- Gross exposure and drawdown are evaluated at decisions only; between decisions nothing watches them.
- The rate limit counts new orders and risk-increasing replaces; cancels are exempt.
- A restore (`adopt`) takes the journal's orders unchecked, even if they exceed today's limits.
- The decision log is in memory until the day ends and is not tamper-evident.
- Peak worst-case exposure is observability only; it costs ~10–30 ns and is not a control.
- Cost: risk stage +70–80 ns at p50, about +25% tick-to-trade on the touch model.

## Phase 5: optional multithreaded pipeline (done)

**Problem.** Every stage of the trading side ran on one thread, so a tick could not be decoded while the previous
one was in risk, and nothing showed what a threaded design would cost or gain. The assignment: an optional
multithreaded mode with clear thread ownership and SPSC rings, the single-threaded mode kept as the baseline, and a
measured comparison that does not assume threads are faster.

**Assessment of the previous implementation.** Reusable as is: `Pipeline`, `RiskEngine`, `OMS`, the gateways, the
matching engine and the feed handler are single-owner objects with no hidden globals, so each can move to one thread
unchanged. Needed refactoring: `MdReceiver` mixed socket reading with arbitration and recovery (split into
`MdReceiver` + `MdSequencer`, so they can sit on different threads); `AlgoSession` mixed day planning with running
pipelines (`plan_run`, `prepare_pipeline`, `close_run`, `DayBook` extracted so both runners share them); `Pipeline`
had no entry point for a decision made elsewhere (`on_decided`, sharing `act_on` with `on_tick`). Not thread-safe
and kept on one thread: everything the OMS touches, the matching engine, every gateway.

**Design** ([docs/architecture.md §16](docs/architecture.md))
- Five threads, each the only writer of its state: md receive → feed (arbitration, recovery, feed handler, day
  plans) → strategy → OMS (risk + OMS + execution, `Pipeline::on_decided`) → gateway (the real gateways). Five rings,
  each with exactly one producer and one consumer thread for its whole life.
- `SpscRing<T>`: power-of-two, preallocated, 64-bit monotonic indices, acquire/release, cached opposite index,
  cache-line separated fields, wait-free push/pop, statistics (pushes, full events, high-water).
- Feedback the other way is not a ring: OMS → strategy through a `SeqLock` per algo (newest position view; the
  strategy adds its own unprocessed intents), so no cycle can deadlock. OMS ⇄ gateway: the OMS keeps draining
  events while the command ring is full.
- Wait policies `--wait spin|yield|block` (block: eventfd doorbell with a fenced lost-wake-up protocol);
  `--cpus` pinning; `--queue-cap`; `--lockstep` (exact results); `--pace-tps` and `--repeat` for file replay.
- Control messages (day start / end, stop) travel in order with the data; shutdown drains every ring; the first
  exception on any thread aborts every wait and reaches the caller after all threads are joined.
- Backpressure everywhere is waiting, never dropping: no order intent and no execution report can be discarded.

**Decisions and trade-offs**
- **Default stays single-threaded.** It is faster here at every rate measured, deterministic, and is what every
  earlier checksum describes.
- **Rings carry copies of trivially-copyable messages** (`GatewayCmd` 216 B, `GatewayEvent` 168 B, the market
  message a few hundred bytes): no allocation and no shared mutable data per message; the cost is a few cache lines
  copied per hop. The one exception is once a day: the `DayPlan` (schedules) is lent by pointer, filled by the feed
  thread before the message is pushed and never touched by it again, its strategies moved out by the strategy
  thread, then only read by the OMS thread; the session keeps it alive to the end.
- **SeqLock instead of a reverse ring** for the position view: the strategy needs the latest state, not every
  state, and the writer must never wait on the strategy.
- **Keep the matching engine and gateways on one thread:** they stay single-threaded on the gateway thread; the OMS
  talks to them only through rings (`QueuedGateway` implements `OrderGateway`, so `Pipeline` did not change).
- **Lockstep as a separate mode**, not the default: exactness costs ~25× throughput.
- **Yield as default policy:** spin is unusable with more threads than cores; block adds ~30 µs per hand-off.
- **Not done:** a bounded-lead mode between lockstep and free running; NUMA / isolated-core experiments
  (impossible on this machine).

**Tests** (23 suites, all pass in Debug / RelWithDebInfo / Release, 0 warnings)
- `test_spsc_ring` (new): empty / full / capacity, peek / pop, wraparound of slots and of counters started near
  2^64, 2 M messages in order between two threads (spin) and 500k (yield, 8 slots), saturation with 2 slots, SeqLock
  never tears under a flat-out writer, the doorbell loses no wake-up in 20,000 sleeps, stop wakes a sleeping
  consumer, ping-pong under every policy.
- `test_threaded` (new): `ThreadedSession` equals `AlgoSession` field by field (every fill) in lockstep, touch and
  book, all policies; free-running touch; 2-slot rings everywhere (exact in lockstep, nothing lost free-running,
  rings verified to fill); fills in order; paced replay; an exception on the gateway thread and on the OMS thread
  reaches the caller with every thread exited; 20 start / stop cycles; latency samples land per thread with nothing
  dropped; stage masks.
- Regression: `--threads st` touch outputs match Phase 0 (6/6), book outputs match Phase 1 (6/6);
  `--threads mt --lockstep` matches both (4/4 files) under every policy with 1,024- and 2-slot rings.
- ThreadSanitizer (`tools/tsan_tests.sh`): 9 test programs + 15 full-pipeline runs, no report. GCC's TSAN does not
  model `atomic_thread_fence` (`-Wno-tsan`); the fenced SeqLock and Doorbell guard only atomic words and have their
  own tests.

**Found and fixed:** B14 lockstep stall under yield (MarkerAck consumed by the day-end settle); B15 lost first
ticks in two-process MT runs (sockets bound after a slow recorder allocation); latency recorder too small for ring 4;
`--latency` start-up +16 ms from pre-faulting unused stages (`StageMask`). Two bugs in my own benchmark, not the
library, found by its output: a pollfd vector shared by two threads (crash), and a consistency check that counted a
stale initial value as torn reads.

**Measurements** ([results/analysis.md](results/analysis.md), raw in `results/phase5/`). 4 vCPUs, mains power,
Docker running. Five threads (six with the exchange) on four vCPUs: spinning configurations are oversubscribed.

| metric (medians of 3 runs) | single-threaded | multithreaded |
|---|---:|---:|
| tick-to-trade p50, file replay paced 1,000 / 5,000 / 20,000 ticks/s (µs) | 17.0 / 6.6 / 1.9 | block 136 / 149 / 240; yield 47 / 18 / 2,168; spin 3,708 / 635 / 6,227 |
| tick-to-trade p99 at 1,000 ticks/s (µs) | 735 | block 1,423; yield 34,016; spin 74,950 |
| two processes, UDP A/B at 2,000 ticks/s, TCP orders: t2t p50 / p99 (µs) | 51.5 / 251 | block 159 / 621 |
| unpaced throughput (ticks/s) and cores | 194,502 at 0.93 | yield 399,892 at 4.34; block 111,620 at 2.15; spin 92,772 at 3.66; lockstep 8,052 |
| ring high-water (of 1,024), paced runs | – | 12–880; full 0 times |
| risk refusals from in-flight orders (3 runs) | 0 | 0 paced ≤ 5,000/s; 4–18 at 20,000/s; 16–260 unpaced |
| ring hand-off, ping-pong round trip p50 (ns) | – | spin 190–230, yield 600–700, block 7,400–32,000, mutex queue 900–1,050 |
| ring throughput (Mmsg/s) | – | 45–73 padded; packed fields 0.37–0.51×; mutex + deque 0.08–0.15× |
| single-threaded mode vs Phase 4, t2t p50 touch / book (ns, 10 pairs) | 241 / 807 → 241 / 836 | – |

**Limitations**
- Simulated: thread ownership and queueing are modelled on common low-latency designs, but nothing here is
  exchange-certified or production-ready, and the numbers come from a laptop VM with four shared vCPUs.
- Free-running multithreaded results depend on scheduling under load; only lockstep is exact.
- The OMS inbox can grow (allocate) if events pile up while the command ring is full; no threaded allocation test.
- Spin and yield need dedicated cores to mean anything; here they measure oversubscription.
- One OMS thread for both algos: the design does not scale the OMS stage itself.
- Lockstep is in-process orders only (a remote exchange's timing cannot be stepped).

## Phase 6: multiple instruments, client accounts and simultaneous parent orders (done)

**Problem.** Everything was single-instrument and single-account: one `Tick` stream, one book, one OMS whose
position the strategy reads, one risk account per algo. The assignment: an instrument master, per-instrument
market state and books, per-instrument sequence tracking and recovery, independent strategies per parent order,
parent/child relationships, client accounts with per-client and per-instrument positions, account-level limits
that orders on different instruments cannot jointly break, per-instrument subscriptions, sharding by instrument
with correct account risk, reproducible multi-instrument workloads clearly separated from real data, and a scaling
benchmark from 1 to 500 instruments.

**Assessment of the previous implementation.** Reusable unchanged: `MatchingEngine` (one per instrument; its
`BookConfig` sizes are configurable, so 500 fit in ~155 KB each), `OMS`, `Execution`, `BookGateway`,
`ScheduleStrategy` + `build_schedule`, `RiskEngine` (one per (client, instrument): every Phase 4 check and
reservation is kept), `SpscRing`, `StageThread`, `cpu_relax`, `checked.h`. Not reusable as is: `Pipeline` bundles
one feed, one strategy, one OMS and one gateway with link-recovery logic and has no hook between risk and
execution, so the desk composes the pieces itself instead of running N pipelines; `FeedHandler` and the Phase 3
recovery work on one sequence stream; `Tick` carries no instrument. The one edit to existing code:
`RiskEngine::reservation_px` became public so the account layer values an order exactly as the pair engine will.

**Design** ([docs/architecture.md §17](docs/architecture.md))
- `InstrumentMaster`: dense ids 1..N, `vector` by id on the hot path, symbol map at set-up only, data origin
  (historical / synthetic) per instrument, CSV loader.
- Protocol v2 (`MdPacketV2`, 60 B): v1 header with version 2, instrument id, channel sequence, and the Tick whose
  `seq` is the instrument's own. `MultiFeedHandler`: per-instrument subscription and state machine (Waiting, Live,
  Recovering, Stale), gap → snapshot requested + bounded buffer of later updates → replay; overflow or a second
  loss → newer snapshot; N attempts → Stale until reset. Simulated `SymbolPublisher` + `SnapshotService`.
- Per parent: `ScheduleStrategy` (TWAP), its own `OMS` and exchange session (children = that OMS's orders, so two
  parents on one instrument never see each other's progress); `ParentId` in the pair engine.
- `AccountRisk`: per client gross / long / short notional over all instruments, open orders, rate, loss kill switch;
  per (client, instrument) a `RiskEngine`. One atomic check-and-reserve on a single owner thread; totals kept
  incrementally (check is O(1), not O(instruments)).
- `PositionLedger` per (client, instrument) from the fills the OMSs accepted: a third independent record,
  compared with the OMSs and the pair engines by `Desk::check_invariants`.
- Sharding: instrument i on shard (i − 1) % K with its book, feed state, parents, OMSs and ledger rows; one central
  risk thread; per shard an SPSC request ring (blocking push, nothing dropped) and an SPSC reply ring sized from
  the one-outstanding-request-per-parent invariant (so the risk thread never blocks and no cycle can deadlock);
  round-robin risk service in batches of 64; `--lockstep`; cooperative abort and first-error rethrow.
- Workloads: `make_workload` (SplitMix64, integer arithmetic, Zipf or uniform rates), optionally one real RELIANCE
  day as instrument 1; loss injection as a pure function of (seed, channel seq), so every sharding loses the same
  packets.

**Decisions.**
- Central risk rather than partitioned credit: exact account limits with no rebalancing protocol; the cost is a
  round trip per decision in sharded mode (measured). Account-sharded risk and credit allocation are described in
  INTERVIEW.md as the next steps.
- One OMS per parent rather than one per (client, instrument): the strategies' progress must be per parent; the
  per (client, instrument) position comes from the ledger.
- Every shard reads the whole channel (one multicast group), and filters: simple and realistic for one channel;
  measured as the reason sharding does not help one hot instrument.
- In-process exchange and recovery service: the network programs stay single-instrument (out of scope; noted).

**Tests** (27 suites; 4 new): `instrument`, `multi_md`, `account_risk`, `desk`; see architecture.md §12. Covered from
the assignment: multiple parents on one symbol (`desk`), concurrent orders from different clients (`desk`
single-threaded and sharded, `account_risk`), independent position accounting (ledger == OMS == risk), shared
account limits across symbols (`account_risk`, `desk` single-threaded and across 3 shards), invalid instrument ids
(master, feed, desk set-up, packets), sparse and uneven rates (`multi_md`, `desk`), symbol-specific recovery
(`multi_md`: one instrument recovers while others trade; out of order; loss during recovery; overflow → stale →
reset; late join; `desk`: untouched instruments trade exactly as in a clean run). Also: sharded lockstep ==
single-threaded (2 and 3 shards, spin and yield), 1-slot request ring, 10 start / stop cycles.

**Found and fixed during Phase 6.**
- B16 (new code): a second loss on an instrument while it recovered left a hole in the replay buffer; the replay
  stopped at the hole and the rest of the buffer was silently dropped. Found because a 100-instrument run showed
  428 symbol gaps for 412 lost packets. Fixed (a hole marks the snapshot unable to join; the replay throws if the
  buffer is ever not contiguous); afterwards 602 lost → 602 gaps. Test: `multi_md` loss during recovery.
- Two test expectations of my own were wrong (a "sparse" instrument that had enough updates; a loss rate that hit
  every instrument, leaving nothing to compare), and the random risk test rejected acknowledged orders (OMS
  anomalies): all corrected.

**Measurements** (results/analysis.md, results/phase6/): 90 scaling runs, 0 disturbed by outside load,
invariants ok in all.

| | 1 instr. | 10 | 100 | 500 |
|---|---:|---:|---:|---:|
| packets/s, single thread | 868k | 839k | 771k | 548k |
| packets/s, 3 shards + risk | 752k | 1.35M | 1.28M | 1.19M |
| tick-to-send p50 / p99 µs, single thread, 20k pkt/s | 10.3 / 74 | 6.5 / 123 | 6.5 / 351 | 7.6 / 410 |
| tick-to-send p50 / p99 µs, 2 shards, 20k pkt/s | 15.0 / 392 | 7.9 / 6,296 | 9.7 / 6,223 | 10.6 / 9,504 |
| RSS after set-up, MB | 35.3 | 36.7 | 50.3 | 110.9 |

Memory ≈ 155 KB per additional instrument with 2 parents. Single-instrument regression: Phase 0 / Phase 1
checksums 6/6 each; TSAN: no reports.

**Limitations.** Synthetic data for every instrument but RELIANCE; in-process exchange, publisher and snapshot
service (no networked multi-instrument feed or order entry); a sparse instrument detects a loss only at its next
update; account exposure valued at each pair's last risk-event mark; every shard filters the whole channel; one
risk thread for all accounts; a strategy re-asks on every update after a risk refusal (refusal storm when an
account limit binds); self-trade prevention per parent session; one trading day; measured on 4 vCPUs with no
isolated cores. Not production-ready; no exchange behaviour is claimed.

## Phase 7: more execution algorithms (done)

**Problem.** Only TWAP and VWAP existed, both sending market orders on a time schedule. The assignment: POV,
iceberg and passive limit-order execution; a strategy configuration with window, parent quantity, urgency, max
child and per-algo parameters; better VWAP profiles; no look-ahead; and a comparison of every strategy on
completion, cost, slippage, participation, fill count and schedule tracking.

**Assessment of the previous implementation.** Reusable: `Strategy` (one virtual `on_market`), `ScheduleStrategy` and
`build_schedule`, `Pipeline::cancel` / `replace` (Phase 2, through the OMS and risk), the OMS lifecycle, the shared book.
Missing: a way for a strategy to manage its working orders (it could only emit new intents and never learned an
order id); a passive-fill rule that does not treat "the price reached us" as a fill; profile options; any metric
beyond cost. A known bias (Phase 0): bars are stamped at their opening time.

**Design** ([docs/architecture.md §18](docs/architecture.md))
- `Strategy` gains optional hooks with no-op defaults (`manages_orders`, `manage(m, OrderControl&)`, `on_sent(id,
  intent)`). `OrderControl` (cancel, replace, look up), implemented by `Pipeline`, is all a strategy can touch.
  TWAP/VWAP/periodic are unchanged. The threaded mode refuses Phase 7 algos.
- `PovStrategy`: target = printed external volume × r / (1 − r), counted from the window start, minus filled +
  open; own fills off the tape on request; parent limit (IOC); deadline rule by urgency.
- `IcebergStrategy` (broker-side): one live slice, replenished only when used up or cancelled by the exchange;
  peg by urgency within the limit; optional re-peg; `amend` (smaller / new limit) and `cancel_all`; window end cancels.
- `PassiveStrategy`: one resting child sized to the next schedule step, re-priced by replace, market orders for the
  shortfall beyond a tolerance by urgency, final-window catch-up at medium / high.
- `vwap_weights`: sum (the old profile, exact), median and capped daily shares, TWAP blend, lookback 0 = all.
- Exchange: `--passive-fill through` (conservative: trade-through only, no locked book). Loader: `--bar-stamp close`.
  Both default to the old behaviour.
- Metrics: `algo_metrics.csv` and a comparison table (completion, costs, participation, orders, fills, resting
  share, cancel / replace requests, volume-tracking gap); `tools/phase7_summary.py` recomputes them independently
  and adds shortfall with unfilled shares charged.

**Decisions.**
- Hooks on `Strategy` rather than a second hierarchy: no change to existing strategies or the threaded mode.
- The comparison runs each algo alone: in one `--algo all` run the algos share the book and take each other's
  liquidity (which one is first on a tick is a hash), which would confound the costs.
- Defaults unchanged (`open` stamps, `at` fill rule, `sum` profile) so every earlier checksum still holds; the
  comparison uses the honest settings and the README says so.
- Participation is defined against total volume including ours (stated in the code, output and docs).

**Tests** (28 suites; new `exec_algos`, plus a Phase 7 case in `hot_path`): see architecture.md §12. Covered from
the assignment: POV targets from external volume only, open orders counted, own fills not raising the target, parent
limit, max child, low-volume ticks, deadline by urgency; iceberg visible portion only, replenishment after full
fill only, partial fills, amend and cancel, window end; passive placement, re-pricing, crossing when behind,
completion, nothing left resting; touching never fills under `through`; VWAP profiles; no look-ahead (afternoon
changed, every morning fill identical, all five algos); no allocation per tick; threaded mode refuses them.

**Found and fixed.** B17 (latent, the TWAP-vs-VWAP pairing took any non-TWAP algo as VWAP), B18 (a misleading
partial-fill message) and B19 (a flaky Phase 6 desk test: it required completion in free-running sharded mode, which
depends on timing; it failed 2 of 20 runs of the committed Phase 6 build too): UPGRADE_ROADMAP.md. The TSAN build
also stopped on a false-positive `-Wmismatched-new-delete` at the hot-path test's replacement operator pair, now
silenced at that pair only. Errors of my own while building it: the test set a POV rate above its
default maximum (the constructor rightly refused); a passive test started behind schedule, so it crossed before
it could rest; the per-algo latency script wrote its CSV via a relative path after changing directory (lost,
fixed, re-run); and the first hot-path test let passive fall behind, so it never re-priced in the measured part.

**Test results** (2026-12-20, final): `tools/phase6_regression.sh` → RelWithDebInfo, Release and Debug: 0
warnings, 28/28 suites; `mini_oms --fill-model touch` 6/6 files match the Phase 0 checksums, `book` 6/6 match
Phase 1; desk single-threaded repeatable and sharded lockstep identical. `tools/tsan_tests.sh`: 33 runs, no reports.
`test_desk` after the B19 fix: 0 failures in 40 runs. Two-process runs (UDP + TCP) of passive, iceberg and POV: exit 0.

**Measurements** (results/analysis.md, results/phase7/): see the comparison table there. Headlines: TWAP −3.2 bp vs
VWAP, VWAP −2.7, POV −1.7 at 93.8% completion, passive +1.3 with 92% filled by resting orders (adverse
selection), iceberg −21.4 bp but 61% complete (level with the others once the unfilled part is charged). Hot path:
no measurable change for TWAP/VWAP (paired vs 80026f4).

**Limitations.** One stock, six comparable days, synthetic depth: no ranking is statistically meaningful. No native
iceberg in the exchange; no slice randomisation; no queue-position model beyond trade-through; POV has no volume
forecast; single-threaded only; a refused intent is retried every tick. Not production-ready; no exchange
behaviour is claimed.

## Phase 8: transaction cost analysis and backtesting (done)

**Problem.** `tools/analyze.py` and `tools/phase7_summary.py` reported a few costs on the observed week under one
set of fill assumptions. The assignment: a reproducible TCA pipeline for all five algos with a full metric set
(average price, VWAP, arrival slippage, shortfall with opportunity cost, bps cost, completion, participation,
schedule tracking, spread cost, simulated impact, fill and rejection statistics); configurable spread, liquidity,
partial-fill, latency, fee, impact and queue models; observations kept apart from assumptions; walk-forward
calibration; rising / falling / sideways / high-volatility / low-liquidity / volume-spike conditions; paired tests
with CIs and no unsupported claims; reconciliation against the C++ logs; charts; and the quality-vs-profit point.

**Assessment of the previous implementation.** Reusable: the shared book with synthetic depth (liquidity and
partial fills, Phase 1), the trade-through fill rule (Phase 7), per-algo runs, `algo_metrics.csv` and fills CSVs,
`--latency`, walk-forward VWAP profiles, `phase7_summary.py`'s recomputation idea. Missing: spread, latency, impact
and queue-probability models; a per-order log (status, cumulative notional) and the schedule the strategy used, so a
reconciliation could not reach below day totals; a walk-forward POV rate (it was fixed by hand); scenarios; any
statistics beyond mean and sd; latency samples (only percentiles).

**Design** ([docs/architecture.md §19](docs/architecture.md))
- C++, all off by default: `SpreadModel` (`--half-spread`, `--spread-range-pct`), `DelayedGateway` decorator
  (`--order-delay-ticks`), synthetic impact from net taking flow (`--impact-bps`, `--impact-decay-pct`), seeded
  touch-fill probability under `through` (`--touch-fill-pct`), walk-forward POV rate (`--pov-rate-bps 0`), order
  and schedule logs, extra metric columns, `--latency-samples`.
- Python, `tools/tca.py` + `tools/tca_config.json`: seeded scenario generator (each bar checked), a run plan
  executed in WSL (each algo alone, 4 at a time), independent recomputation of every metric, reconciliation with
  exit 1 on mismatch, paired statistics (bootstrap CI, exact sign-flip permutation test, Holm), fees, 6 charts,
  `results/phase8/tca_summary.md`.

**Decisions.**
- Keep money in C++ integers and statistics in Python. The simulator stays deterministic and allocation-free;
  analysis can change without touching the hot path.
- Fees in Python only: they are proportional to traded value and don't change any decision.
- Paired sign-flip test instead of a t-test: 6 days, no normality assumption, exact. Holm, because 8 comparisons
  per experiment. The summary states the smallest possible p rather than ranking.
- Cost decomposition against the mid **at the order's decision**, not at the fill tick: at the fill tick every
  passive fill looks aggressive (my first version did this; caught because passive showed 0% passive fills).
- Large parent run twice: under the default limits (`limits_bind`, shows the risk engine in the TCA) and with
  limits sized to the order (`large_parent`, compares execution).

**Tests** (29 C++ suites, new `tca_models`; 15 Python tests, `tests/python/test_tca.py`): delayed orders meet a
later tick; impact moves the book, decays, resets daily and is capped both ways; touch probability 0 / 100 / ~50%
and reproducible; spread from the bar range; walk-forward POV rate ignores today; order and schedule logs; scenario
transforms keep OHLC order and the grid and are seeded; shortfall with opportunity cost; decomposition; fees;
walk-forward schedule; permutation test exact and Monte-Carlo; Holm; bootstrap. Integration: the reconciliation
itself (141,115 checks on every run), a repeat run and a truncated-history run. Tampering with one schedule line, one
POV rate and one fill price was caught.

**Found and fixed.** In my own new code: the impact product `bps × flow × price × 10` could overflow 64 bits at the
largest accepted settings, and a large negative shift could push a bid to zero or below. Now a 128-bit intermediate,
capped at ±50% of the price, with a test. Also mine: the touch-fill test read engine stats through a pointer after
the engine was replaced; the capped-impact test first tripped its own loss kill switch. **Found, not fixed (B20):**
the Phase 5 free-running threaded comparison fails intermittently (HEAD `98d92d5` 7 of 20 runs). On the failing day
every order went unanswered. The test now prints the differing fields; see UPGRADE_ROADMAP.md.

**Test results** (2026-12-20, final): `tools/phase6_regression.sh results/phase8/regression` → RelWithDebInfo,
Release, Debug: 0 warnings, 29/29; `--fill-model touch` 6/6 match the Phase 0 checksums, `book` 6/6 match Phase 1;
desk single-threaded repeatable, sharded lockstep identical. `tools/tsan_tests.sh`: 33 runs, no reports. Python:
15/15. `tools/tca.py all`: 85 runs + 5 latency runs, exit 0 each, 141,115 checks, 0 mismatches. Two earlier
regression runs each had one `threaded` failure (B20).

**Measurements** (results/analysis.md, results/phase8/): on the observed days no strategy difference survives
correction (smallest possible p 0.031 with 6 days); passive +4.1 bp shortfall vs TWAP [+3.0, +5.3], consistent in
every scenario but model-bound (+1.6 with a one-bar delay); iceberg 27% complete and worst shortfall on rising days
despite "beating" VWAP by 75 bp; POV +9.5 bp vs TWAP under ×10 impact; a ₹26 crore parent stops at 39% under default
limits. Hot path paired vs `98d92d5`: touch unchanged; book +20 ns p50 (1.5%, 7 of 8 pairs), p99 lower. Models on:
+120–140 ns per tick.

**Limitations.** One stock, 7 days; bar-based VWAP; every model is an uncalibrated assumption (linear per-bar
impact, fixed touch probability, latency in whole bars); synthetic scenarios reuse the observed noise; fees
illustrative. This is a simulator's TCA, not a statement about real execution on NSE. Not production-ready.

## Phase 9: performance engineering (done)

**Problem.** Profile mini_oms before optimizing; measure every stage, throughput under load, CPU and memory with
perf, strace and time; investigate compiler levels, inlining, allocations, cache and branch behaviour, alignment,
reuse, affinity, context switches, Nagle, poll vs epoll, blocking vs nonblocking, busy polling vs sleeping, and
logging; keep only changes that fix a demonstrated bottleneck, each with bottleneck, hypothesis, change,
before/after and trade-offs; separate sanitizer builds; DPDK only if the environment allows a real experiment.

**Assessment of the previous implementation.** Already there: per-stage `--latency` (p50 to max), `--perf`,
`--repeat`, `--pace-tps`, wait policies and pinning for the threaded mode, allocation-free hot path (tested), TSan.
Missing: hardware counters and flat profiles, system-call profiles, a per-component micro-benchmark, a
reproducible experiment set, ASan/UBSan. Profilers were not installed and there was no sudo: unpacked into
`~/proftools` from the Ubuntu packages.

**What the profile showed** ([docs/PERFORMANCE.md](docs/PERFORMANCE.md) §2): code stages are tens of
nanoseconds; in book mode ~600 ns of the ~870 ns tick-to-trade is the exchange's synthetic-depth refresh inside
the window; the microseconds are system calls (journal `write()` ~1 µs per record, loopback TCP `send()` 8–30
µs) and waking up after sleeping (every stage 2–5× slower).

**Kept.**
- Order journal: copy into a preallocated `MAP_SHARED` file mapping instead of `write()` per record; same
  durability and file format. 1.0 → 0.2 µs per record; with `--journal`, book tick-to-trade p50 2,344 → 972 ns.
- `--pace-wait spin` and `--rx-wait spin`: spin instead of sleeping; tick-to-trade p50 paced 11.1 → 5.9 µs,
  two-process 52.5 → 26.1 µs, for a core. Defaults unchanged.
- `MINI_OMS_TCP_NAGLE=1` experiment knob; `-DOMS_ASAN=ON` and `tools/asan_tests.sh`; `bench_hotpath`;
  `tools/phase9_profile.sh`, `phase9_experiments.sh`, `phase9_verify.sh`.

**Rejected after measurement** (reverted): reusing emptied book levels during the refresh (−39% in the
micro-benchmark on a 0/±1-tick price walk, slower on the recorded ticks, p99 +290 ns paired, throughput −5%,
2× branch misses; patch kept in `results/phase9/rejected_level_reuse.patch`); a `match` overload without
`std::optional` (no change); `recvmmsg` for the UDP lines (no change in the receive stage).

**Not changed, with the measurement**: compiler flags (beyond `-O1` all within noise end to end; all seven
builds give identical fills); CPU pinning (0 migrations either way); Nagle (no effect on loopback at this load);
epoll (2–4 descriptors); the threaded pipeline (spin/yield oversubscribe 4 vCPUs: thousands of involuntary
switches, millisecond tails).

**Found and fixed.** UBSan: five references bound to fields of the packed `Tick` (`std::max`, `push_back`) in
`md_receiver.cpp`, `multi_md.cpp`, `matching_engine.cpp`, `test_md_feed.cpp`, `test_udp.cpp`: misaligned,
undefined behaviour that x86 hides; `types.h` already forbade it. Mine, during the phase: the first mapped
journal zeroed one byte of every page on reopen, including pages holding the kept records (caught by the
existing torn-tail and restart tests).

**Tests.** New in `test_journal`: records survive a writer that dies without destructors (forked child,
`_exit`), and a journal that grows past its first chunk replays in order. `test_md_feed` and `test_udp` fixed.
`bench_hotpath` runs the refresh on both the synthetic and the recorded stream.

**Test results** (2026-12-20, final tree): `tools/phase6_regression.sh results/phase9/regression` →
RelWithDebInfo, Release, Debug: 0 warnings, 29/29; touch 6/6 match the Phase 0 checksums, book 6/6 match
Phase 1; desk repeatable and lockstep identical. `tools/asan_tests.sh`: 29/29 suites and 8 program runs, no
reports (after two rounds of fixes). `tools/tsan_tests.sh`: 33 runs, no reports. `test_threaded` failed once
in 11 runs during the phase (B20; the failing check was not captured), 10/10 afterwards.

**Measurements** (results/analysis.md, docs/PERFORMANCE.md, results/phase9/): paired against `3859b9c`, file feed
without journal (no kept change on this path): touch p50 381 → 380 ns, book 1,368 → 1,332 ns (8 of 8 lower, but
identical instruction counts: layout, not claimed); p99 touch 927 → 802, book 2,881 → 2,971.

**Limitations.** WSL2 on a laptop: no isolated cores, host work on the same cores, VM exits that flush caches, no
kernel perf samples, frequency throttling during the final run (pairing cancels it); loopback only, so Nagle,
NIC and kernel-bypass effects cannot be measured. DPDK / Onload / AF_XDP: future work, not attempted. Not
production-ready.

## Final phase: integration, validation and documentation (done)

**Problem.** Ten phases each verified themselves. The question now is whether they work *together*, and whether the
system's invariants hold end to end, not only inside unit tests: across processes, failures, threads and many
instruments. The documentation also has to be complete and honest enough to present.

**Assessment.** The OMS, risk engine and desk had invariant checkers, but a normal `mini_oms` run never called
them, only the tests and the desk did. So a two-process failure-injection run could not show its accounting held.
There was no check across the process boundary that the exchange and the OMS agree. The regression scripts were per
phase. B20, an intermittent `--threads mt` failure, was still open. The README's headline numbers were from Phase 0
and Phase 1, and the README said the strategies only send market orders, which stopped being true in Phase 7.

**Design and implementation.**
- `day_invariant_failure` (`session.cpp`), called by `close_run` for every pipeline-day in both session types:
  OMS invariants, risk invariants, filled ≤ parent, nothing on the other side, peak worst-case long and short ≤
  limits. Tallied in `DayBook::invariants`. Stdout is unchanged when everything holds (the byte-for-byte regression
  compares it), and `invariants: ok (N pipeline-day(s) ...)` goes to stderr. A failure prints
  `INVARIANTS BROKEN ...` on stdout and exits with status 3. `--algo periodic` checks OMS and risk. Peak gross is
  not asserted (it is marked at the last price, so a price move can raise it without a decision).
- `tools/check_two_process.py`: the exchange's accepted orders, executed fills and participant shares must equal the
  sum over the OMS states rebuilt from every journal. For the anonymous protocol the OMS may know less, never
  more, and the gap must be covered by UNCERTAIN orders.
- `tools/final_validation.sh`: regression, integration, risk, network (12 scenarios), concurrency, desk, sanitizers,
  bench. One PASS/FAIL line per check in `results/final/summary.txt`, exit 1 on any failure. `tools/demo.sh`: build,
  tests, four demonstrations.
- **B20 fixed** (`thread_gateway.h/.cpp`). Reproduced under load: 4 stress copies on 4 vCPUs gave 259 of 600 runs
  differing, against 0 of 300 idle. Instrumented: every lost event was a report for a slot already closed with the
  matching generation. Cause: an ABA problem. The day-end settle treated `link.done[slot] == sent_` as "nothing
  more can come", but `done` is per slot, reused daily, and reset only when the gateway thread applies the next
  Open. A gateway lagging a day still showed yesterday's final count, which equals today's sent count on identical
  days. Fix: `done_word(gen, count)` publishes the generation with the count. After the fix: 0 of 600 under the same
  load. New test `settle_ignores_another_days_done_count` fails against the old comparison.
- Docs: new `docs/order_lifecycle.md`, `network_protocol.md`, `risk_management.md`, `concurrency.md`,
  `execution_algorithms.md`, `INTERVIEW_PREP.md` (pitch, walkthrough, tick-to-trade trace, order story, 66
  questions, failure table, resume bullets). README rewritten. `architecture.md` §21. Roadmap row and B20 entry.

**Found and fixed while building the validation** (in the new scripts, before any result was used):
- The pass/fail flag was set inside a function piped to `tee` (a subshell), so a run with FAILs printed OK.
- Two checks read a CSV column that does not exist (`filled`; the column is `filled_qty`), so one of them passed
  vacuously.
- The first "tight limits" scenario never bound (every order fills at once; bars are 60 s of market time apart).
- The benchmarks ran from `/tmp`, which is tmpfs here, so the journal's fsync was free. They now run from ext4.
- Running from the ext4 work directory, `bench_hotpath` could not find the recorded ticks and skipped those rows. It
  is now given `--data` with an absolute path.
- `tools/tca.py --out` worked only two levels below the repo root (the generated `runs.sh` hard-coded `../..`). It now
  derives the depth from the output path. The default `results/phase8` script is unchanged.

**Tests.** 29 C++ suites (one new test in `threaded`), the Python TCA tests, and `tools/final_validation.sh`
(results in `results/final/summary.txt`, details in `results/analysis.md`).

**Limitations.** The validation runs on one 4-vCPU WSL2 laptop VM over loopback. The network scenarios cover the
fault options the exchange has (loss, cuts, resting orders across cuts, no recovery service). An exchange restart
mid-run is covered only by the tests (`exchange_restart_fails_reconciliation`). Two-process runs are not
deterministic in timing, so they are checked by reconciliation, not by checksums. Not production-ready, not
exchange-certified, not for live execution.

## Outstanding

- [x] Phase 0 committed (`ea53a4b`).
- [x] Phase 1 committed (`7b796ab`).
- [x] Phase 2 committed (`d4cadde`).
- [x] Phase 3 committed (`f3406ac`).
- [x] Phase 4 committed (`9f17cea`).
- [x] Phase 5 committed (`5b1159e`).
- [x] Phase 6 committed (`80026f4`).
- [x] Phase 7 committed (`98d92d5`).
- [x] Phase 8 committed (`3859b9c`).
- [x] Phase 9 committed (`6a7d6b1`).
- [ ] Commit the final phase (left to the user; uncommitted working tree).
- [x] B20 fixed in the final phase (generation-tagged done counter).
- [ ] Re-run `tools/paired_latency.sh` and `tools/run_baseline.sh` on mains power for clean absolute numbers.
- [ ] B7, P1–P3, P5 and the rest of P4: proposed phases in the roadmap. B4, B5, B6, B8 fixed in Phase 3 (B6: 10/10
  full-speed runs ok); B3, B13 and the risk part of P4 fixed in Phase 4.
- [ ] Phase 4 follow-ups: cancel working orders on a kill-switch trip; one account across both algos in `mini_oms`.
- [ ] Phase 5 follow-ups: a bounded-lead mode between lockstep and free running; an allocation test for the threaded
  path; bound the OMS inbox; measure on isolated cores (not possible on this machine).
- [ ] Phase 6 follow-ups: back-off after a risk refusal (refusal storm); networked multi-instrument feed and order
  entry; per-instrument heartbeats or "suspect on channel gap"; a channel per shard; account-sharded risk or credit
  allocation; periodic re-mark of account exposure; self-trade prevention per client; multi-day desk runs.
- [ ] Phase 9 follow-ups: a flat array of levels for the synthetic refresh (~600 ns of book tick-to-trade);
  journal growth off the trading thread; a faster CRC (table-free or slicing-by-8); kernel bypass on hardware
  that supports it; measure the spin options on isolated cores.
