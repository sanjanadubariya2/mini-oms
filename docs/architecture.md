# mini_oms architecture

Phase 0 audit baseline (commit `21df30e`), updated through every upgrade phase and the final integration phase (§21).
Topic guides: [order_lifecycle](order_lifecycle.md), [network_protocol](network_protocol.md),
[risk_management](risk_management.md), [concurrency](concurrency.md), [execution_algorithms](execution_algorithms.md),
[PERFORMANCE](PERFORMANCE.md), [INTERVIEW_PREP](INTERVIEW_PREP.md). This is a **local simulator**: it replays
historical 1-minute bars, and the "exchange" is a program in this repository. Nothing here
connects to a real market, and no behaviour below should be read as how NSE/BSE actually work
unless it says so.

## 1. Processes

```
+------------- exchange process: ./build/exchange ---------------------------------+
|  CSV replay --record--> MdRecoveryServer (ring of last N ticks)                  |
|      |                       ^ TCP :31002 retransmit / snapshot                  |
|      v                       |                TCP order server :31001          |
|  UDP publisher               |                 sessions keyed by session_key,  |
|      |                       |                 report log for replay, dedup,   |
|      +--- each tick ---> MatchingEngine: ONE shared book (book, default)        |
|                          or ExchangeSim per session (touch)                     |
+---+--------------------------+-----------------------^-----------------+--------+
    | UDP lines A + B          | RetransmitRequest     | Logon/NewOrder/ | LogonAck/ExecReport/
    | (unicast or multicast)   | SnapshotRequest       | Cancel/Replace/ | STATUS / Heartbeat
    v                          | (on demand)           | Status/Heartbeat| (+ replay after logon)
+---+--------------------------+-----------------------+-----------------v--------+
|  MdReceiver: A/B arbiter + FeedRecovery -----stale?----> FeedHandler.valid      |
|  [1] Feed Handler -> [2] Strategy -> [3] Risk -> [4] Execution -> TcpOrderGateway|
|                         ^                              |  (session state machine,|
|                         |                              v   reconnect + backoff)  |
|                         +-- position, open orders -- [5] OMS <- Pipeline link   |
|                                                       |       phase: Live/Outage/|
|                                                       v       Reconciling/Failed |
|                                          OrderJournal (append-only, write-ahead) |
+-----------------------------------------------------------------------------------+
mini_oms process: ./build/mini_oms
```

There are two ways to run it:

| mode | market data | orders | exchange |
|---|---|---|---|
| `--feed file` (default) | CSV read in-process | in-process (`--orders sim`): `BookGateway` → one `MatchingEngine` shared by all pipelines (book), or one `ExchangeSim` per pipeline (touch) | none |
| `--feed udp` | `MdReceiver` on 1 or 2 UDP ports | `TcpOrderGateway` → `exchange` (`--orders tcp`) | separate process; `--fill-model` chosen on the `exchange` command line |

`--fill-model touch|book` (default `book`) selects the exchange's fill model on both programs. `touch` is the
original unlimited-liquidity model, kept as the regression mode: it reproduces the Phase 0 outputs byte for byte
(`docs/BASELINE.md`). `book` is the limit order book of §13.

File mode is fully deterministic. UDP mode is deterministic in *which* packets are dropped (seeded
RNG), but not in *timing*, so late fills vary from run to run (see §8).

Phase 3 options (all off or backward compatible by default, except the order session, which now logs on):
`--recovery-port` (mini_oms; the exchange serves on 31002 by default), `--mcast-a/--mcast-b/--mcast-iface`
(both), `--order-session logon|anonymous`, `--heartbeat-ms`, `--journal DIR`, `--replay-journal FILE` (mini_oms),
`--cancel-on-disconnect`, `--retransmit-window`, `--drop-orders-at` (fault injection) on the exchange. See §14.

## 2. Component map

| Component | Header | Source | Responsibility |
|---|---|---|---|
| Core types | `types.h` | – | `Price`/`Qty` (int64 paise/shares), `Tick` (packed, 44 B), `MarketState`, `OrderIntent`, `Order`, `ExecReport`, `Fill`, `PositionView` |
| CSV loader | `csv_loader.h` | `csv_loader.cpp` | Exact decimal → paise parsing, `load_bars_csv`, `bars_to_ticks` (synthetic ±5 paise spread) |
| Time helpers | `time_util.h` | – | IST date / seconds-of-day by integer arithmetic (no TZ database) |
| Clock | `clock.h` | – | `mono_ns()` = `steady_clock` (CLOCK_MONOTONIC via vDSO) |
| Instrument master | `instrument.h` | `instrument.cpp` | Phase 6: dense numeric instrument ids, symbol, tick, lot, reference price, data origin (historical / synthetic); CSV loader |
| Multi-instrument market data | `multi_md.h` | `multi_md.cpp` | Phase 6: wire protocol v2 (`MdPacketV2`: instrument id, channel seq, per-instrument seq), deterministic loss injection, `SymbolPublisher` + `SnapshotService` (simulated), `MultiFeedHandler` (subscriptions, per-instrument gap detection, buffered snapshot recovery, stale marking) |
| Synthetic workloads | `synthetic_md.h`, `rng.h` | `synthetic_md.cpp` | Phase 6: seeded multi-instrument random walks with Zipf or uniform rates, optionally merged with one real RELIANCE day; SplitMix64 |
| Account risk | `account_risk.h` | `account_risk.cpp` | Phase 6: per-client limits summed over instruments on top of one Phase 4 `RiskEngine` per (client, instrument); atomic check-and-reserve; decision log |
| Desk | `desk.h` | `desk.cpp`, `desk_main.cpp` | Phase 6: per-instrument engines and feed state, one strategy + OMS + session per parent, position ledger, single-threaded or sharded by instrument with a central risk thread; the `desk` program |
| MD wire format | `md_protocol.h` | – | 48 B packet = 4 B header (magic, version, type) + `Tick`; `EndOfSession` control message |
| UDP sockets | `udp.h` | `udp.cpp` | RAII non-blocking UDP socket; multicast sender/receiver (join on an interface, loopback, TTL 1) |
| MD publisher | `md_publisher.h` | `md_publisher.cpp` | Sends each tick on lines A/B, seeded random drop per line, `end_session` ×3 |
| MD receiver | `md_receiver.h` | `md_receiver.cpp` | `poll()` loop over line sockets + `PollHook` fds + recovery connection; stamps rx time; validates packets; stale callback |
| Feed arbiter | `feed_arbiter.h` | `feed_arbiter.cpp` | A/B merge: in-order, once per seq; holds early ticks (`std::map`); Skip policy (give up after 10 ms, hard bound per tick) or Hold policy (recovery decides); seq sanity window; counts lost / dup / recovered / overflows |
| MD recovery | `md_recovery.h` | `md_recovery.cpp` | Phase 3: `FeedRecovery` state machine (Live / Retransmitting / Snapshotting / Stale), `MdRecoveryServer` (ring window, retransmit + snapshot over TCP), `MdRecoveryClient` |
| Order journal | `journal.h` | `journal.cpp` | Phase 3: append-only, CRC-32 framed write-ahead log of OMS inputs; `replay_journal` rebuilds an OMS; torn-tail truncation; fsync policy |
| [1] Feed handler | `feed_handler.h` | `feed_handler.cpp` | Seq gaps / stale, price sanity, maintains `MarketState` (incl. running VWAP) |
| [2] Strategy | `strategy.h` | `strategy.cpp` | `Strategy` interface (+ Phase 7 optional order-control hooks, `OrderControl`); `PeriodicStrategy` (Phase 2); `ScheduleStrategy` (TWAP/VWAP via cumulative schedule + catch-up) |
| Execution algos | `exec_algos.h` | `exec_algos.cpp` | Phase 7: `PovStrategy`, `IcebergStrategy` (broker-side), `PassiveStrategy`; `vwap_weights` (sum / median / capped / TWAP blend); `volume_tracking_gap_pct` |
| Simulation models | `delayed_gateway.h`, `csv_loader.h`, `matching_engine.h` | `csv_loader.cpp`, `matching_engine.cpp` | Phase 8: `DelayedGateway` (order latency in bars), `SpreadModel`, synthetic impact and touch-fill probability in the book; TCA in `tools/tca.py` (§19) |
| Analytics | `analytics.h` | `analytics.cpp` | Day split, bucket volumes for VWAP profile, window benchmarks, `cost_bps` |
| [3] Risk | `risk.h` | `risk.cpp` | Phase 4 `RiskEngine` (one account): child / notional / parent / long / short / gross / open-order / rate limits, price collar, stale data, loss and drawdown kill switch (persistent, manual reset), atomic check-and-reserve, reservations synced from the OMS, decision log; `ConcurrentRiskEngine` for threads (§15) |
| [4] Execution | `execution.h` | `execution.cpp` | Registers the order in the OMS, then `gateway.send_order` |
| Gateway interface | `gateway.h` | – | `OrderGateway`: `send_order`, `poll_reports`, `wait_for_reports`, `on_market_tick`, `fd` |
| [5] OMS | `oms.h` | `oms.cpp` | Order state machine, position, exact cost basis, realized/unrealized P&L, fill log |
| Pipeline | `pipeline.h` | `pipeline.cpp` | Wires boxes 1–5 for one strategy; latency instrumentation; `settle()` |
| Algo session | `session.h` | `session.cpp` | Per-day runner: builds TWAP/VWAP schedules, one `Pipeline` per algo per day, results/CSV output |
| Order-entry protocol | `order_protocol.h` | `order_protocol.cpp` | v4: orders, cancel/replace, reports (§3); session layer Logon / LogonAck / Heartbeat / StatusRequest; `StreamDecoder` (length-prefixed reassembly, version given at construction) |
| Checked arithmetic | `checked.h` | – | `checked_mul` / `checked_add` (`__builtin_*_overflow`) |
| Pre-faulting | `prefault.h` | – | `prefault(vector, n)`: reserve + one volatile write per page |
| Order book | `order_book.h` | `order_book.cpp` | Price-time priority book: `pmr::map` levels, intrusive FIFO per level, generational order ids (§13) |
| Matching engine | `matching_engine.h` | `matching_engine.cpp` | `MatchingEngine` (validation, DAY/IOC/FOK, sessions, synthetic depth, reports), `BookConfig`, `FillModel`, `BookGateway` (in-process `OrderGateway`) |
| TCP sockets | `tcp.h` | `tcp.cpp` | RAII non-blocking TCP, `TCP_NODELAY`, `MSG_NOSIGNAL`; `BufferedConn` (bounded output queue, partial writes, EINTR/EAGAIN, injectable `IoOps` for tests) |
| TCP gateway | `tcp_gateway.h` | `tcp_gateway.cpp` | `OrderGateway` over TCP (client side). Anonymous mode (pre-Phase 3) or session mode: logon, heartbeats + liveness, bounded exponential reconnect backoff, resume from last exec id, STATUS requests, never resends |
| Touch fill model | `exchange_sim.h` | `exchange_sim.cpp` | `ExchangeSim`: fills at touch, rests non-crossing limits; also an in-process `OrderGateway`. The `touch` regression mode |
| Order server | `order_server.h` | `order_server.cpp` | TCP listener; connections (`Conn`) are separate from sessions (`SessionRec`, keyed by session_key, outlive connections): report log for replay, ClOrdID dedup, heartbeats + dead-peer detection, STATUS answers, take-over of a stale connection, cancel-on-disconnect (configurable), fault injection. Book mode: each session is a `MatchingEngine` session on one shared engine; touch mode: each session owns an `ExchangeSim` |
| Latency | `latency.h` | `latency.cpp` | Preallocated per-stage sample buffers (only the stages in a `StageMask`), nearest-rank percentiles, merge, CSV |
| SPSC ring | `spsc_ring.h` | – | Phase 5: bounded wait-free single-producer single-consumer ring, acquire/release indices, cached opposite index, cache-line separated fields, statistics (§16) |
| SeqLock | `seqlock.h` | – | Phase 5: single-writer latest-value cell over atomic words (OMS → strategy position view) |
| Threading | `threading.h` | `threading.cpp` | Phase 5: wait policies, `Doorbell` (eventfd, lost-wake-up protocol), `idle_wait`, `backoff`, `StageThread`, pinning, thread CPU time |
| Thread gateway | `thread_gateway.h` | `thread_gateway.cpp` | Phase 5: `GatewayCmd`/`GatewayEvent`, `GatewayPort` (OMS side, cycle breaker), `QueuedGateway` (an `OrderGateway` that queues to the gateway thread), `GatewayHost` (gateway thread) |
| Threaded session | `threaded_session.h` | `threaded_session.cpp` | Phase 5: `ThreadedSession`, the five-thread TWAP/VWAP runner (file replay or UDP), lockstep mode, queue / thread reports |
| CLI | `cli.h` | – | Option parsing helpers |
| Programs | – | `main.cpp`, `exchange_main.cpp` | `mini_oms` and `exchange` entry points |
| Analysis | – | `tools/analyze.py` | Recomputes benchmarks from raw bars + fills, cross-checks the C++ run, charts, `results/analysis.md` |
| Data fetch | – | `tools/fetch_data.py` | yfinance 1-minute bars → `data/*.csv` |
| Baseline | – | `tools/run_baseline.sh`, `tools/baseline_summary.py` | Reproducible build/test/benchmark capture (Phase 0) |
| Paired A/B | – | `tools/paired_latency.sh` | HEAD vs working tree, alternating, same machine state (Phase 2) |
| Recovery benchmarks | – | `bench/bench_recovery.cpp` | Arbiter cost, MD recovery round trip over TCP, journal append, reconnect and reconciliation time (Phase 3) |
| Threading benchmarks | – | `bench/bench_spsc.cpp`, `tools/phase5_summary.py`, `tools/tsan_tests.sh` | Ring throughput (padded / packed / mutex), ping-pong per wait policy, SeqLock; summary tables; ThreadSanitizer run (Phase 5) |

## 3. Wire formats (simulated, not NSE/BSE formats)

All wire structs are packed with `#pragma pack(push, 1)`, trivially copyable, and sent in **host byte order**
(little-endian on both ends). Real exchange protocols specify byte order explicitly; this one doesn't need to.

| message | size | direction | fields |
|---|---:|---|---|
| `Tick` | 44 | MD | seq u64, ts_ns i64, bid/ask/last i64 paise, volume u32 |
| MD packet | 48 | MD | header {magic, version, type} + `Tick`, or `EndOfSession{last_seq}` |
| `NewOrderMsg` | 31 | client → exchange | hdr {length u16, type, version = 3}, cl_ord_id u64, side, ord_type, qty i64, limit_px i64, tif (DAY/IOC/FOK) |
| `CancelRequestMsg` | 12 | client → exchange | hdr, cl_ord_id u64 |
| `ReplaceRequestMsg` | 28 | client → exchange | hdr, cl_ord_id u64, new_qty i64 (new **total** quantity), new_px i64 |
| `ExecReportMsg` | 86 | exchange → client | hdr, exec_type (ACK/FILL/REJECT/CANCELLED/REPLACED), cl_ord_id, exch_order_id u64, exec_id u64, last_qty, last_px, cum_qty, leaves_qty, order_qty, limit_px, ts_ns (all i64), reason u8 |
| `CancelRejectMsg` | 38 | exchange → client | hdr, cl_ord_id, exch_order_id, exec_id (u64), response_to (CANCEL/REPLACE), reason u8, ts_ns i64 |

**Versioning.** The header carries a version byte and the decoder refuses any other version as a protocol error
(the connection is dropped). Both programs are built from this repository, so they are upgraded together; there is no
negotiation and no support for mixed versions. Migration history: v1 → v2 (upgrade Phase 1) added `tif`,
`leaves_qty`, `reason`; v2 → v3 (upgrade Phase 2) added the cancel/replace requests, `CancelRejectMsg`, and
`exch_order_id`, `exec_id`, `cum_qty`, `order_qty`, `limit_px` on every report. `NewOrderMsg` kept its v2 layout.

Field meanings: for CANCELLED, `last_qty` is the quantity cancelled; `leaves_qty` is what is still working after the
event (0 once terminal); `order_qty`/`limit_px` are the order's *current* terms (they change on REPLACED). Exec ids
come from one exchange-wide counter and only increase, so every report is unique and ordered within a session.

**v3 → v4 (upgrade Phase 3): the session layer.** Existing messages are unchanged; v4 adds:

| message | size | direction | fields |
|---|---:|---|---|
| `LogonMsg` | 24 | client → exchange | hdr, session_key u64 (non-zero), last_exec_id u64 (resume point; 0 = new), heartbeat_ms u32 |
| `LogonAckMsg` | 21 | exchange → client | hdr, status (NEW / RESUMED / UNKNOWN_SESSION), instance_id u64 (changes when the exchange restarts), replayed u32, heartbeat_ms u32 |
| `HeartbeatMsg` | 12 | both | hdr, ts_ns i64 |
| `StatusRequestMsg` | 12 | client → exchange | hdr, cl_ord_id u64 |
| `ExecReportMsg` type STATUS | 86 | exchange → client | the order's current exch id, last exec id, cum, leaves, terms; reason NOT_RECEIVED if the exchange never had it. Never logged or replayed |

A client that does not send `Logon` first is an *anonymous* session and gets exactly the v3 behaviour (no dedup, no
replay); a v3 peer is refused by the version check. The exchange answers `Logon` by replaying, in order, every logged
report of that session with `exec_id > last_exec_id`, then `LogonAck`. Replay is by exec id, not by a per-message
sequence number: exec ids already order a session's reports, so no second numbering was added.

**Market-data recovery (TCP, its own version byte `kMdRecVersion = 1`, types 32+):** `RetransmitRequest`
{req_id u32, from u64, count u32} (20 B) → count × `RecoveredTick` {req_id, Tick} (52 B) then `RetransmitDone`
{req_id, status OK / OUT_OF_WINDOW / TOO_LARGE, count, first_kept, last_seq} (29 B); `SnapshotRequest` {req_id}
(8 B) → `Snapshot` {req_id, status OK / EMPTY / UNAVAILABLE, Tick} (53 B).

## 4. Tick-to-trade flow

### In-process (`--feed file`)

`main` → `AlgoSession::on_tick(t)` → for each algo's `Pipeline::on_tick(t, rx_ns = 0)`:

1. `gateway_->on_market_tick(t)`: touch: `ExchangeSim` updates bid/ask and fills any resting limit that now crosses.
   Book: `BookGateway` forwards to `MatchingEngine::on_tick`, which applies each tick once (by seq) however many
   gateways forward it, and only after it passed the same price checks as the feed handler (B1 fix): expire DAY
   orders on a new date, replace the synthetic depth (§13).
2. `deliver_reports()`: reports so far → `OMS::on_exec_report`.
3. **[1]** `FeedHandler::on_tick`: seq check (stale → drop, gap → count), price check (`bid <= 0 || ask < bid || last <= 0` → drop), update `MarketState`.
4. **[5]→[2]** `OMS::view(last)` builds a `PositionView`; `Strategy::on_market(m, pos)` returns an optional `OrderIntent`.
5. **[3]** `RiskEngine::check_and_reserve(intent, parent, m, feed stale, ts)`: every limit, then the reservation (§15).
   After each report in steps 2 and 7, `RiskEngine::sync` brings the reservation and position up to the OMS's view.
6. **[4]** `Execution::send`: `OMS::on_new_order` (NEW, id = n+1) then `gateway.send_order(order)`.
   Touch: `ExchangeSim` immediately queues ACK + FILL (market orders fill in full at the touch).
   Book: `MatchingEngine::add_order` queues ACK, one FILL per maker order hit (possibly at several prices), and
   CANCELLED for an IOC remainder the book could not fill.
7. `deliver_reports()` again: the OMS sees ACK → ACKED, FILL(s) → PARTIALLY_FILLED / FILLED, CANCELLED → CANCELLED
   within the same tick.

With the shared book, the pipelines of one `AlgoSession` (TWAP and VWAP) compete for the same liquidity on the
same tick. Which pipeline goes first on a tick is chosen by a hash of the tick's seq (`AlgoSession::on_tick`):
deterministic, and without a period a schedule could line up with. In touch mode the order has no effect.

### Two processes (`--feed udp`)

`exchange` loop: `server.poll(until next tick time)` → `publisher.publish(tick)` on A (and B) →
`server.on_tick(tick)` (book: the shared engine sees it once; touch: every session's `ExchangeSim`). After the last tick: `end_session` ×3,
then keep serving until all sessions disconnect or `--linger-sec`.

`mini_oms`: `MdReceiver::run` → `poll()` wakes → `rx_ns = mono_ns()` → read packets from each line → validate
→ `FeedArbiter::on_packet` releases ticks in sequence → callback → `AlgoSession::on_tick(t, rx_ns)` → steps 1–7
above, except that step 6 writes a `NewOrderMsg` to that pipeline's TCP socket and the reports come back
**later**. They are picked up by the `PollHook` (order sockets share the receiver's `poll()`) or at the next
tick's `deliver_reports()`. At day end `Pipeline::settle(2000 ms)` waits for any order still open.

### Timing boundaries (`--latency`), exactly as implemented in `pipeline.cpp`

| stage | start | end | notes |
|---|---|---|---|
| md receive → pipeline | `rx_ns` (poll wake-up) | `Pipeline::on_tick` entry | includes packet validation, arbitration, any hold-back behind a gap, and earlier pipelines on the same tick |
| feed handler | before `FeedHandler::on_tick` | after | |
| strategy | after feed handler | intent returned | **includes `OMS::view()`** |
| risk check | intent returned | `check()` returned | |
| order send | risk passed | `Execution::send` returned | in-process includes matching (`ExchangeSim` or `MatchingEngine`); TCP includes the `send()` syscall |
| tick-to-trade | `rx_ns` (UDP) or pipeline entry (file) | `Execution::send` returned | in-process also includes step 1–2 (`on_market_tick`, report delivery) |
| order round trip | **risk passed** (before send) | batch of reports polled | first non-FILL report per order (ACK or REJECT); measured before the OMS processes the batch |

Each `mono_ns()` read costs ~20–30 ns on this machine and is inside the measured intervals.

## 5. Order lifecycle (upgrade Phase 2)

States are the OMS's view (`OrderStatus` in `types.h`); transitions are driven only by reports from the exchange,
except the two client requests, which the OMS applies before sending them.

```
                       request_cancel()                       CANCELLED
                 +--------------------> PENDING_CANCEL ------------------> CANCELLED
                 |                        |  ^ FILL (stays pending,          (released on
                 |        CANCEL_REJECT   |  | fewer leaves)                 confirmation only)
                 |   <--------------------+  |
 PENDING_NEW --ACK--> WORKING --FILL--> PARTIALLY_FILLED --FILL (leaves 0)--> FILLED
     |                 |  ^                  |  ^
     | REJECT          |  | REPLACED /       |  | REPLACED / CANCEL_REJECT
     v                 |  | CANCEL_REJECT    |  |
  REJECTED             +--+-----------> PENDING_REPLACE --FILL (leaves 0)--> FILLED
                    request_replace()        (old terms in force until REPLACED)

 any live state --(connection lost, or a FILL whose cum_qty disagrees)--> UNCERTAIN
 UNCERTAIN --(a later report whose cum_qty matches what the OMS has seen)--> the state that report implies
```

Rules, all deterministic (each is a unit test in `tests/test_order_lifecycle.cpp`):

| situation | OMS behaviour |
|---|---|
| fill arrives while a cancel is pending | applied; order stays PENDING_CANCEL with fewer leaves; reservation = new leaves |
| order fully filled before the cancel completes | FILLED; the exchange's later CANCEL_REJECT (`TooLateToCancel`) is counted in `late_rejects` and changes nothing |
| replace rejected | back to WORKING / PARTIALLY_FILLED with the **old** quantity and price; `pending_*` cleared |
| replace accepted | `qty`/`limit_px` take the new terms; checked against what was requested |
| duplicate report (same or older `exec_id` for that order) | dropped before any state change, counted in `duplicate_reports` |
| report for an unknown order id | counted (`unknown_order_reports`) and as an anomaly; nothing changes |
| REJECT `DuplicateId` for an order that is already live | refers to a second submission, not the original: counted, ignored |
| any other report illegal for the state (fill before ACK, second ACK, overfill, REPLACED with nothing pending, CANCELLED of a different quantity) | anomaly; state unchanged |
| FILL whose `cum_qty` ≠ OMS cum + `last_qty` | a report went missing: order → UNCERTAIN, fill not applied |
| order connection lost (`OrderGateway::connected()` false) | every live order → UNCERTAIN; the pipeline sends nothing more |

**Reservations (risk).** Every order carries `reserved`, the worst case it can still add to the position, and
`open_buy_qty`/`open_sell_qty` are their sums (checked by `OMS::check_invariants`). Live states reserve their leaves.
PENDING_CANCEL keeps its reservation until CANCELLED arrives (a cancel can lose the race to a fill). PENDING_REPLACE
reserves `max(old leaves, new qty − cum)`, so neither outcome can exceed what risk approved. UNCERTAIN keeps its last
reservation. Terminal states reserve nothing.

**Requests.** One outstanding request per order: `request_cancel` / `request_replace` refuse anything that is not
WORKING or PARTIALLY_FILLED (and replace only limits, only to a total above the filled quantity, only a real change).
The request is identified by the order's own client id; FIX would give it a new ClOrdID (see INTERVIEW.md).
`Pipeline::replace` first runs `RiskGate::check_replace` (Phase 4: `RiskEngine::check_and_reserve_replace`, which
holds max(old, new) quantity at max(old, new) price; see §15): new size and notional like a new order, and the
position limit on the increase only.

**Exchange side.** Book (`MatchingEngine`): cancel/replace work on resting orders; anything else gets CANCEL_REJECT
with `UnknownOrder` (id never seen today) or `TooLateToCancel` (seen, not resting). A replace to the same price with a
lower quantity is reduced in place and **keeps time priority** (`OrderBook::reduce`, O(1)); a price change or a
quantity increase is taken out, REPLACED, then re-entered like a new order (it can trade, and it rests at the back).
A replace that leaves nothing to work (`new_qty <= cum`) is `InvalidReplace`. Touch (`ExchangeSim`): the same messages
on resting limits only; replace to a marketable price fills in full at the touch.

- Touch fills: **ACK then FILL** (in full) for a marketable order, ACK for a resting limit, REJECT for invalid
  qty/price or no market yet.
- Book: REJECT (with a reason) or ACK, then zero or more FILLs, then CANCELLED for whatever will not rest:
  `IocRemainder`, `FokUnfillable`, `Expired` (end of the trading day), `SelfTrade`, `UserCancel`; a resting order
  whose session closed is cancelled without a report (the session is gone).
- Position: `open_cost_` holds the exact cost of the open shares in paise. Per order, `cum_notional` is exact and the
  average price is rounded half up only for display (`rounded_avg_price`). Flips from long to short realise P&L on
  the closing part and open the remainder at the fill price.
- Strategy progress: `target − (filled + reserved)` on its side, so an order in flight, a pending cancel and the
  larger terms of a pending replace all count as done until resolved.
- Kill switch: trips when `total_pnl <= −max_loss` at check time and **latches** (only a restart clears it). With the
  switch tripped, a replace that does not add risk is still allowed.

## 6. Ownership

```
main
 ├─ LatencyRecorder (stack, optional)  ── raw non-owning pointer ──> Pipeline / AlgoSession
 ├─ unique_ptr<MatchingEngine> (file feed + book only), declared before AlgoSession so it outlives every BookGateway
 ├─ MdReceiver ── owns UdpSocket[], FeedArbiter
 └─ AlgoSession
     └─ Run per algo per day
         ├─ unique_ptr<ScheduleStrategy>
         └─ unique_ptr<Pipeline>
              ├─ Strategy&                      (reference into Run)
              ├─ unique_ptr<OrderGateway>       (ExchangeSim | BookGateway{MatchingEngine&, SessionId} | TcpOrderGateway owning TcpSocket + StreamDecoder)
              ├─ FeedHandler, OMS               (by value)
              ├─ RiskEngine                     (unique_ptr, or a shared account: RiskEngine&, owner outlives the pipeline)
              └─ Execution { OMS&, OrderGateway& }   declared last: refers to members above
exchange
 ├─ MdPublisher ── owns Line{UdpSocket}, mt19937_64
 ├─ MdRecoveryServer ── owns listener, ring vector<Tick>, vector<unique_ptr<Conn{BufferedConn, StreamDecoder}>>
 └─ OrderServer ── owns listener TcpSocket,
                   vector<unique_ptr<SessionRec{key, log, seen ids, ExchangeSim | book SessionId, Conn* (non-owning)}>>,
                   vector<unique_ptr<Conn{BufferedConn, StreamDecoder, SessionRec* (non-owning)}>>,
                   unique_ptr<MatchingEngine> (book mode)
   Sessions outlive connections: a Conn and its SessionRec point at each other; detach() clears both pointers
   before either is destroyed. MdReceiver owns MdRecoveryClient and FeedRecovery (which holds FeedArbiter& and
   RecoveryChannel& into the same MdReceiver). main owns the OrderJournals; each Pipeline holds a raw pointer and
   is destroyed (day end) before them.
MatchingEngine ── owns arena buffer -> monotonic_buffer_resource -> unsynchronized_pool_resource (declared in that order),
                  OrderBook (maps on the pool), pmr client-id index, per-session outboxes
```

`--threads mt` (Phase 5): main owns the `ThreadedSession`, which owns (in its `Impl`) the five rings, the doorbells,
one SeqLock per algo slot, the per-thread `LatencyRecorder`s, the `MdReceiver` / `MdSequencer` (network mode), the
`StageThread`s, and the `Pipeline`s (created and destroyed on the OMS thread only). The real gateways live in
`GatewayHost` on the gateway thread; the OMS-side `QueuedGateway` holds only a reference to the `GatewayPort`. The
`MatchingEngine` (book) is owned by main and touched only by the gateway thread. Every object has exactly one
thread that may mutate it (§16).

All sockets are RAII, move-only (closed in the destructor). `Pipeline` is non-copyable because `Execution` holds
references into it. In `--threads st` nothing is shared between threads (§7).

## 7. Threading and I/O

- **Both processes are single-threaded by default.** Phase 5 adds an optional five-thread trading side
  (`--threads mt`, §16): SPSC rings, a SeqLock, eventfd doorbells, no locks on the data path. Without it: no locks, atomics or queues. (Phase 4 adds `ConcurrentRiskEngine`, one
  mutex around a `RiskEngine`, for multi-threaded callers; only tests and `bench_risk` use threads.) Each process runs one event loop
  (`poll` in `mini_oms`, `ppoll` in `exchange`). Phase 3 adds sockets to those loops (recovery connection, order
  sessions, recovery server), not threads. Timers (heartbeats, reconnect backoff, recovery timeouts) are checked on
  every loop pass; the receiver wakes every 1 ms while recovery is busy. Only `test_md_recovery` and
  `bench_recovery` use a second thread, to run the recovery server while the receiver loop blocks.
- All sockets are non-blocking. The trading side never blocks on the order socket in the hot path; only
  `settle()` at day end blocks (bounded at 2 s).
- Because the exchange is single-threaded, publishing a tick and matching orders are serialised: an order that
  arrives while the exchange publishes waits for the loop.

## 8. Determinism

| aspect | file mode | UDP/TCP mode |
|---|---|---|
| tick sequence | fixed (CSV) | fixed, minus dropped packets |
| which packets drop | – | fixed by `--seed` (`mt19937_64`) |
| when reports arrive vs ticks | same tick (synchronous) | depends on OS scheduling → late fills vary |
| results | byte-identical every run and across -O0/-O2/-O3 (verified, `docs/BASELINE.md`) | identical to file mode whenever no fill is late; any late fill can change a price (Phase 3: 18 two-process comparisons, every zero-late run identical, `results/phase3/net/identity_summary.txt`) |
| recovered ticks (Phase 3) | – | the *data* is complete (lost 0), but a recovered tick is processed after the exchange has moved on, so decisions on it fill late |
| shared book | same: engine state depends only on the call sequence; first mover per tick from a hash of seq | order *arrival* at the exchange depends on timing, so who trades first can differ |

`--threads mt --lockstep` reproduces file-mode results exactly; free-running `--threads mt` does whenever the consumer
threads keep up, and depends on scheduling when they do not (§16).

Nothing iterates an unordered container to produce output. `late_fill_orders()` uses an `unordered_set`
but only to count.

## 9. Memory allocation

Hot path (per tick / per order) after warm-up: **no heap allocation**, verified by `tests/test_hot_path.cpp`,
which replaces global `operator new`. This is how:

- `OMS::reserve`, `Pipeline::reserve` (4,096 orders/day, and 4 fills per order for the fill log, since the book can
  split an order), and reused report buffers (`clear()` keeps capacity).
- **Pre-faulted**, not just reserved (`include/prefault.h`): the OMS order and fill logs, the pipeline's send-time
  and report buffers, and the book's order slots get one write per 4 KiB page at reservation time, so no page fault
  lands on the hot path (Phase 1 finding: a page fault costs ~2 µs here and set the in-process p99).
- Book: the order slots, free list, scratch and outbox vectors are reserved up front; price-level map nodes and the
  client-id index come from a `pmr` pool over a preallocated arena (`BookConfig::arena_bytes`). Verified by a
  second `hot_path` test: two pipelines on one engine, synthetic depth rebuilt every tick, partial fills and IOC
  cancels, zero allocations after warm-up. Past `capacity` resting orders or an exhausted arena the engine still
  works but allocates.
- Orders are stored in `std::vector<Order>` indexed by `id − 1`, with no node-based containers.
- Phase 4 risk: reservations pre-faulted with the pipeline's `reserve()`; the decision-log ring and the rate ring
  are allocated when the engine is built. A kill-switch trip writes and fsyncs the state file once (`--risk-state`
  only): blocking I/O on the hot path, accepted because trading is stopping.
- `std::optional<OrderIntent>` is returned by value, and no `std::string` is built per tick.
- Phase 5 (`--threads mt`): ring storage is allocated in the constructor; messages are trivially copyable and copied
  by value; push / pop never allocate. Latency recorders are allocated and touched before the threads start, each
  only for the stages its thread records. The OMS's per-slot inboxes reserve 1,024 events and grow (allocate) only if
  more pile up while ring 4 is full. The feed thread builds the day's `DayPlan` (schedules) at each day boundary, as
  `AlgoSession` does; pipelines are created on the OMS thread at DayStart. `test_threaded` does not count
  allocations; the single-threaded `hot_path` test still does.

Allocations that remain, all off the measured steady state:

- `FeedArbiter::pending_` is a `std::map`, so each held packet allocates a node. This only happens after a gap.
- Phase 3: `BufferedConn` queues bytes the kernel would not take (grows to the backlog, bounded by `max_queued`);
  the exchange's per-session report log grows by one report per event (for replay); STATUS requests allocate an
  id vector once per reconciliation. The journal appends without allocating (reused buffers) but makes one
  `write()` per record: on by `--journal` only, and that syscall is on the trading path (§14).
- `AlgoSession::today_` and `history_` grow per tick/day (`today_` is reserved at day start). Building schedules and `DayResult` allocates at day boundaries.
- `StreamDecoder::buf_` grows to the largest backlog, then is reused.
- `ExchangeSim::take_reports()` returns a new vector. It is used by tests only; the gateway path uses `poll_reports(out)`.
- The `std::function` callbacks (`TickCallback`, `PollHook`, `GatewayFactory`) are set up once. Each call is an indirect call, not an allocation.

## 10. Extension points

- `Strategy`: any `on_market(MarketState, PositionView) -> optional<OrderIntent>`.
- `OrderGateway`: any order transport. `ExchangeSim`, `BookGateway` and `TcpOrderGateway` exist.
- `GatewayFactory` (in `AlgoSession`): one gateway per pipeline per day.
- `TickCallback` + `PollHook` (in `MdReceiver`): any consumer of arbitrated ticks; extra fds on the same `poll()`.

## 11. Build

CMake ≥ 3.16, C++17 (`CMAKE_CXX_EXTENSIONS OFF`). All sources build into one static library `oms_core`; the two
programs (`desk`, Phase 6, is a third), 29 test executables, `bench_book`, `bench_recovery`, `bench_risk`, `bench_spsc` and `bench_hotpath` link it (and `Threads::Threads`). Default build type is `RelWithDebInfo` (`-O2 -g -DNDEBUG`). Warnings:
`-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion` (not `-Werror`). `-DOMS_TSAN=ON` builds
everything with ThreadSanitizer (Phase 4; `-Wno-tsan`, see §16; run it with `tools/tsan_tests.sh`, Phase 5); `-DOMS_ASAN=ON` builds it with AddressSanitizer + UndefinedBehaviorSanitizer (Phase 9, `tools/asan_tests.sh`; the two cannot be combined); there are no coverage, LTO or `-march` options. Benchmarks: the `--latency` runs (`tools/run_baseline.sh`) and
`bench_book` (order book micro-benchmarks, Phase 1).

## 12. Tests (ctest, no framework: `tests/check.h`)

| test | covers |
|---|---|
| `csv_loader` | exact price parsing, malformed rows, monotonic timestamps, `bars_to_ticks` |
| `feed_handler` | normalisation, gaps (incl. first tick mid-stream), stale/duplicate, bad prices |
| `risk` | Phase 4: every limit at its boundary (qty, notional, long, short, gross, open orders, rate window, collar), invalid orders, no / crossed / stale market data, B3 valuation, overflow refused, limits validated; parent limits and over-execution through a delayed gateway; reservations through partial fills, pending cancel racing a fill, fill before cancel completes, reject, UNCERTAIN and NOT_RECEIVED, duplicate reports, replace (worst case, reject, kill switch), restore (`adopt`); kill switch latch, reset reason, re-trip, manual, drawdown, persistence across restarts and a corrupt state file; decision log contents, ring overwrite, CSV; atomics counter-example; 4 threads on `ConcurrentRiskEngine` within limits; two pipelines sharing one account |
| `oms` | lifecycle incl. partial fills, reject releases open qty, CANCELLED releases the remainder, bad cancels are anomalies, position and P&L |
| `exchange_sim` | rejects (no market, bad order), market at touch, limit rests then fills, round trip through OMS |
| `strategy` | schedule maths, catch-up, no overshoot, child cap, sell side, time helpers |
| `analytics` | day split, bucket volumes, benchmarks, bps |
| `pipeline` | end-to-end TWAP on a synthetic day, risk stopping the algo |
| `session` | per-day runner, VWAP profile weighting, fair competition on a shared book, a day without fills |
| `md_feed` | MD wire format, every arbiter case |
| `udp` | real sockets on localhost: A/B recovery, double loss, lost end-of-session, junk, `PollHook` |
| `order_protocol` | encode/decode, byte-at-a-time and coalesced streams, corrupt input, v2 fields and bad enums; v3 messages, cancel-reject response-to and reasons, a v2 peer refused |
| `tcp` | market round trip, resting order filled on a later tick, independent sessions, disconnect, garbage, connection refused, two sessions trading on the shared book, disconnect cancels resting orders, pipeline over TCP == in-process (touch and book) |
| `latency` | percentiles, recorder overflow, every stage recorded |
| `hot_path` | zero heap allocations over 6,000 ticks / 4,000+ orders after warm-up (touch, and two pipelines on a shared book); `prefault()` leaves no page faults (`getrusage`) |
| `order_book` | levels, FIFO, multi-level sweep, partial fills, cancel (head/middle/tail, stale generational ids), self-trade, `fillable`, 20,000-step randomised comparison with a naive reference book |
| `matching_engine` | every Phase 1 scenario: market order at one / several levels, partial fill, resting limit, price-time priority, cancel, duplicate id, invalid price/qty, deterministic replay; IOC/FOK/DAY expiry, session close, synthetic depth, bad and stale ticks, checked arithmetic, Pipeline + BookGateway partial fills |
| `order_lifecycle` | Phase 2: every OMS state transition and race in the table of §5, multiple partial fills and rounding, illegal transitions, UNCERTAIN; engine cancel / cancel-reject, unique exec ids, replace keeping vs losing priority, marketable replace, invalid replaces; touch cancel/replace; over real TCP: fill racing a cancel (touch, book full fill, book partial) and a replace round trip; `Pipeline::replace` risk check; disconnect → UNCERTAIN, nothing sent; 3,000-step seeded random workload with invariants after every step and engine/OMS traded-quantity agreement |

| `session_recovery` | Phase 3 over real TCP: logon new / zero key refused; disconnect after a fill but before its report (replay, fill counted once, duplicate reports ignored); replay starts after the last seen exec id; disconnect before ACK (order reached the exchange: ACK + cancel-on-disconnect replayed); order sent while down never resent (STATUS → NOT_RECEIVED → REJECTED); STATUS of a resting order; duplicate ClOrdID refused, also across a reconnect; anonymous sessions unchanged; heartbeats detect a silent exchange and a silent client; bounded reconnect gives up; exchange restart → UNKNOWN_SESSION → pipeline halts, nothing resubmitted; a TWAP pipeline survives two drops with exchange and OMS fills equal; partial writes / EINTR / EAGAIN / slow consumer and partial reads / EOF through a scripted `IoOps` |
| `journal` | CRC-32 check value; replaying a whole day's journal twice gives the same OMS twice; torn tail cut and appending resumes cleanly; mid-file corruption stops replay; wrong session / not a journal refused; fsync policy; trading-process restart over TCP twice (unread fill replayed once; an order journalled but never sent becomes REJECTED via NOT_RECEIVED), final journal replays to the same OMS |
| `spsc_ring` | Phase 5: empty / full / capacity rounding, peek and pop, wraparound of slots and of 64-bit counters started near 2^64, 2 M messages between two threads in order (spin, 1,024 slots) and 500k (yield, 8 slots), saturation with 2 slots, SeqLock never tears under a flat-out writer, doorbell loses no wake-up (20,000 sleeps), stop wakes a sleeping consumer, ping-pong under every policy, CPU list parsing |
| `instrument` | Phase 6: dense ids, lookup, invalid ids (0, beyond the master), duplicate / bad definitions refused with nothing half-added, CSV load and malformed rows |
| `multi_md` | Phase 6: protocol v2 round trip and rejection of wrong length / magic / version 1 / type, v1 decoder refuses v2; loss injection rate and order independence; subscriptions and unknown ids; duplicates and bad prices; one instrument recovers while the others keep trading (state == publisher after replay); out-of-order arrival; a second loss during recovery (retry); buffer overflow → retries → STALE → reset; late join; unsolicited snapshot; generator reproducible, well formed, Zipf vs uniform rates, historical day kept as is |
| `account_risk` | Phase 6: unknown pairs / clients / instruments; orders on three instruments exhaust one account gross limit (the fourth is refused though its pair would pass; a cancel frees room); clients independent; partial fills and UNCERTAIN keep reservations; open orders and rate across instruments; loss limit kills every instrument, reset needs a reason; pair refusals pass through untouched; overflow refused; 4,000-step random sequence over 2 clients × 5 instruments with invariants and gross at approval <= limit |
| `desk` | Phase 6: two parents of one client on one instrument plus another client's opposite parent (independent OMSs, per (client, instrument) positions); determinism; account limit binding across instruments; invalid instrument / client / quantity, unknown-id packets, a parent refused at registration; Zipf rates with sparse instruments (no child without an update, sparse parents underfill); per-instrument recovery leaves untouched instruments identical to a clean run; sharded lockstep == single-threaded (2 and 3 shards, spin and yield); free-running sharded consistent; account limits hold across 3 shards (gross and open orders); 1-slot request ring loses nothing; 10 start / stop cycles; run configuration checked |
| `exec_algos` | Phase 7: POV arithmetic, volume before the window ignored, open orders counted, own fills off the tape, parent limit (IOC, nothing beyond it), deadline by urgency (low underfills < medium < high completes); iceberg: one child at a time, replenish after full fill only (not on a partial), amend down / below filled, cancel_all, window end cancels; touching the price fills under `at` but not under `through`, trading through does; passive re-prices, crosses when behind, completes at medium, low ends within tolerance, nothing left resting; VWAP sum / median / capped / blend / lookback; no look-ahead for all five algos; bar stamp; threaded mode refuses Phase 7 algos |
| `tca_models` | Phase 8: delayed orders meet a later tick (and stay open meanwhile); impact moves the synthetic book, decays, resets daily, and is capped at ±50% both ways; touch fills: 0% never, 100% always, 50% about half and reproducible; spread from the bar range, rounded up to the tick; walk-forward POV rate from earlier days only (today's volume cannot change it), first day skipped; order and schedule logs |
| `threaded` | Phase 5: `ThreadedSession` vs `AlgoSession` field by field (every fill): lockstep in touch and book under every policy; free-running touch; 2-slot rings everywhere (lockstep exact, free-running loses nothing, rings really fill); fills in order; paced replay; an exception on the gateway thread and on the OMS thread reaches the caller and every thread exits; 20 start / stop cycles; latency stages land in their thread's recorder with nothing dropped; stage masks |
| `md_recovery` | arbiter hard wait bound and seq sanity window (B8); Hold policy; retransmit fills holes out of order; out-of-window → snapshot; stale until a snapshot works; timeouts and late answers; recovery buffer overflow; unfillable hole does not loop (regression); missing tail; stale data stops the strategy; over real UDP + TCP: one line dead, both lines lossy (all recovered), lost tail after end-of-session, out-of-window snapshot, unrecoverable gap → stale → trusted again; multicast A/B on loopback |

## 13. Exchange: the shared limit order book (upgrade Phase 1)

**Simulated.** The data is 1-minute bars: there is no historical order book. Everything below that is not a
participant order is a *model*.

```
              mini_oms sessions (TCP, or BookGateway in-process)
                 | NewOrder (side, type, qty, limit, tif)       ^ ACK / FILL(leaves) / CANCELLED(reason) / REJECT(reason)
                 v                                              |
  +-------------- MatchingEngine (one per exchange) ------------+-----------------------------+
  |  validate: duplicate id -> qty -> price (> 0, <= max, on tick grid) -> overflow bound     |
  |            -> no market yet                                                               |
  |  FOK pre-check (fillable)      per-session outboxes  <-- FILL to maker and taker          |
  |        |                                  ^                                               |
  |        v                                  |                                               |
  |  +----------------------------- OrderBook -------------------------------------------+   |
  |  | bids: pmr::map<Price, Level, greater>     asks: pmr::map<Price, Level, less>       |   |
  |  |   1318.95 [o7 50] <-> [syn 120]             1319.05 [syn 120] <-> [o9 30]           |   |
  |  |   1318.90 [syn 120]                         1319.10 [syn 120]                       |   |
  |  |   ...  (Level = qty, count, head, tail: FIFO, intrusive list through slots_)        |   |
  |  | slots_: vector<Slot>, order id = (generation << 32) | (slot + 1)                    |   |
  |  +-------------------------------------------------------------------------------------+   |
  |        ^                                                                                  |
  |  on_tick(seq, bid, ask, volume): once per seq, valid prices only                          |
  |    new IST date -> expire DAY orders; cancel last tick's synthetic orders;                |
  |    submit synthetic asks/bids (depth_levels x qty) -- each MATCHES first, then rests       |
  +------------------------------------------------------------------------------------------+
                 ^
          historical tick replay (bid/ask = close -/+ 5 paise, volume = bar volume)
```

### Matching algorithm

`OrderBook::match(side, limit, qty)`: while quantity remains and the best opposite level is acceptable (any price
for a market order; `<= limit` for a buy, `>= limit` for a sell), walk that level's FIFO from the head. Each maker
trades `min(maker.leaves, remaining)` **at the maker's price**; a fully filled maker is unlinked and its slot freed;
an emptied level is erased. A maker from the taker's own session is cancelled instead (self-trade prevention,
cancel-resting policy) and the sweep continues. The remainder then rests (DAY limit, appended to the tail of its
level: time priority) or is cancelled (market, IOC). FOK first asks `fillable()` (the same walk, read-only) and
cancels without trading if the book cannot fill all of it.

### Data structure choice

| option | best price | add at price | cancel by id | iteration in price order | notes |
|---|---|---|---|---|---|
| **`std::map<Price, Level>` per side (chosen)** | O(1) (`begin()`) | O(log L) | O(1) via stored `Level*` (+ erase if empty) | yes | stable nodes; L (live levels) is small (~10 synthetic + participants) |
| `std::unordered_map<Price, Level>` | O(L) scan or a separate heap | O(1) avg | O(1) | no | no ordering: the sweep needs ordered levels |
| flat array ladder indexed by `(px - base) / tick` | O(1) amortised (track best) | O(1) | O(1) | yes | fastest, but needs a price band and recentring; prices here drift ~5% over the week |
| `std::deque<Order>` per level | | O(1) push_back | O(n) middle erase | | cancel from the middle is the problem |
| `std::list<Order>` per level | | O(1) | O(1) with a stored iterator | | one heap node per order |
| **intrusive list through a slot vector (chosen)** | | O(1) | O(1) | | no per-order allocation; slots reused via a free list |

Order lookup is a generational index into `slots_` rather than an `unordered_map<id, Order*>`: O(1) without hashing,
and a stale id (slot freed and reused) is detected by its generation. The engine maps a session's *client* order id
to the exchange id with one `pmr::unordered_map` (duplicate check and client cancel), cleared every trading day.

Complexity and iterator/pointer validity are documented at the top of `include/order_book.h`.

### Synthetic depth and the historical replay

Rules (`BookConfig`, all on the command line: `--depth-levels`, `--depth-bps`, `--depth-min`, `--tick-size`):

- Each tick replaces **all** synthetic orders: `depth_levels` levels per side, one tick (5 paise) apart, starting at
  the tick's bid and ask, each holding `max(depth_min_qty, volume x depth_bps / 10,000)` shares
  (default 5 levels, `max(100, 1% of the bar's volume)`).
- Liquidity taken by a participant is **not** replenished until the next tick. Within a tick, orders compete for it.
- Synthetic orders are submitted through the matcher: when the new market has moved through a participant's
  resting limit, the synthetic order trades with it at the participant's price (the same outcome as the touch
  model, which fills a crossed resting limit at its limit price).
- Synthetic depth never carries over: there is no persistent market impact, no queue position for participant
  orders relative to the real (unknown) queue, and no trade-through volume model (a passive order only fills when
  the bid/ask moves through it).
- With `--depth-levels 0` the only liquidity is what the sessions post, so sessions trade only with each other.

The defaults are chosen to be plausible for a liquid large-cap, not calibrated to NSE order-book data. Results
under `book` are **sensitive** to these parameters (`results/analysis.md`) and should be read as "what happens if
depth looks like this", not as a forecast of real execution.


## 14. Recovery (upgrade Phase 3)

Everything here is a **simulation** of mechanisms real venues offer, run on 127.0.0.1. It is not NSE/BSE's
retransmission or recovery protocol, not FIX session-level, and not certified against anything.

### Transport reliability vs execution guarantees

TCP guarantees that the bytes of *one connection* arrive in order, without loss or duplication, *while the connection
lasts*. It says nothing about:

- whether the exchange **processed** an order whose connection dropped after `send()` returned (the bytes may be in
  the client's kernel buffer, on the wire, in the exchange's buffer, or acted on);
- whether a report the exchange wrote was ever **read** by the client;
- anything across **two connections**, or across a restart of either process;
- a peer that is hung but whose kernel keeps the connection open (TCP keepalive takes minutes by default).

So the application adds its own guarantees: an identity that survives connections (session_key), an ordered
replayable record (exec ids + the exchange's report log), deduplication of client order ids, liveness (heartbeats),
an explicit "I don't know" state (UNCERTAIN), a way to ask (STATUS), and a durable local record (the journal).

### Order link: gateway state machine (`TcpOrderGateway`, session mode)

```
            connect + Logon{key, last_exec_id}
  Down ───────────────────────────────────────> LoggingOn ── LogonAck ──> Up
   ^  ^                                           |                       |
   |  └─── backoff: initial·2^n, capped ──────────┘ refused / timeout     | EOF, error, garbage,
   |        (n < max_attempts, else Failed)                               | 3 heartbeats silent
   └──────────────────────────────────────────────────────────────────────┘
```

Every successful logon increments `epoch`. `resumed` is true only if the exchange answered RESUMED (or NEW when we
never had a session) and its `instance_id` is unchanged. While Down, `send_order` / `cancel_order` /
`replace_order` are **dropped and counted**, never queued: whatever the OMS did not get acknowledged becomes
UNCERTAIN and is settled by asking.

### Order link: pipeline phases (`Pipeline::check_connection`, after every batch of reports)

```
 Live ──link not Up──> Outage ──logon, resumed──> Reconciling ──every STATUS answered, none uncertain──> Live
  (mark_all_uncertain)    |   (STATUS for each order still UNCERTAIN       |
                          |    after the replay)                           ├─ still uncertain ──> Failed
                          ├─ logon not resumed (exchange restarted /       └─ link drops again ──> Outage
                          |   unknown session) ──> Failed
                          └─ gateway Failed (gave up reconnecting) ──> Failed
```

No new intents are sent unless Live; cancels/replaces are refused. Failed is terminal for the pipeline: an operator
decision, because the only automatic options left (resubmit, or assume) can duplicate an order or lose a position.

How the exchange makes resumption safe: sessions outlive connections; every report goes into the session's log
before it is sent; a logon replays everything after `last_exec_id` *before* `LogonAck`, so when the pipeline sees the
new epoch, the replay has already been applied; a NewOrder with a ClOrdID the session already used is refused
(REJECT DUPLICATE_ID, not logged) after any queued reports for the original, so it cannot overtake its ACK; a
connection that takes over a session first has the old connection's unread input processed (orders the client
sent before giving up on it).

Cancel-on-disconnect (default on, `--cancel-on-disconnect 0` to keep orders resting): resting orders are cancelled
when the connection drops, and the CANCELLED reports go into the log, so the client learns about them on replay.

### Journal and restart

Write-ahead: NewOrder (after the OMS assigns the id, before the send), Cancel / Replace (before the send), every
report (before the OMS applies it, STATUS answers included), and Uncertain (the link dropped). Replay calls the same
OMS functions in the same order, so the rebuilt OMS is identical (checked field by field in `test_journal`). Restart:

1. replay the journal into a scratch OMS to find the resume point (highest exec id);
2. connect and log on with that resume point; the exchange replays what was missed;
3. `Pipeline::restore`: replay again into the pipeline's OMS, mark every live order UNCERTAIN (journalled);
4. the normal Outage → Reconciling path: replayed reports, then STATUS for whatever is still uncertain;
5. an order journalled but never sent gets NOT_RECEIVED → REJECTED. Nothing is resubmitted.

Durability: `FsyncPolicy::None` (default) survives a process crash, not power loss; `Always` survives power loss.
Measured on this machine (`results/phase3/bench`): None p50 ≈ 1.0 µs / p99 ≈ 4–5 µs per record on ext4, but ≈ 0.5 ms
on `/mnt/c` (9p); Always p50 ≈ 2.5 ms / p99 ≈ 4.5–5.3 ms. Not done: group commit, replication, journal rotation,
risk state (the kill switch restarts untripped; positions are rebuilt from fills, so position limits hold).

### Market data: `FeedRecovery` (on top of the arbiter in Hold policy)

```
 Live ──hole waited ab_wait (A/B chance) ──> Retransmitting ──all ticks back──> Live
   ^        └─ hole > max_retransmit ──┐        | refused / timeout / overflow / link lost
   |                                   v        v
   |                               Snapshotting ──snapshot ≥ hole──> Live  (gap counted lost)
   |                                   | failed / timeout / snapshot older than the hole
   |                                   v
   └──────── snapshot retry OK ──── Stale ──(retry every snapshot_retry)──┐
                                     ^____________________________________┘
```

- A hole is a range before the first held tick, or a missing tail once EndOfSession said the last seq.
- While waiting, ticks behind the hole are **buffered** in the arbiter (bounded by `max_pending`; past it the oldest
  hole is skipped, counted in `overflows`, and recovery resynchronises with a snapshot).
- **Stale**: the feed cannot vouch for its data. `FeedHandler::set_data_stale(true)`: ticks still update the state,
  but `MarketState.valid` is false and the strategy is not called, so no orders. Cleared when a snapshot applies.
- A snapshot here is the latest tick (each tick is full top-of-book + bar volume): prices are restored exactly, the
  volume of unrecovered ticks is lost and counted. A real incremental book feed would need a full book snapshot.
- Without `--recovery-port`, nothing changes: Skip policy, holes given up after 10 ms, exactly as before.

Measured: arbiter 5–7 ns per packet with or without recovery; a recovery round trip over loopback TCP p50 ≈ 100 µs,
p99 ≈ 0.2–0.5 ms (1–1000 ticks or a snapshot); in two-process runs at 500 ticks/s with 5% loss on each line, every
tick was recovered (lost 0) with recovery max 11–16 ms, against 3–8 ticks lost per run without it. The cost is
latency: ticks behind a hole wait `ab_wait` (10 ms) plus a round trip; at 500 ticks/s late fills were as high or
higher than without recovery, at 50 ticks/s far lower (`results/analysis.md`).

### B-list items closed

B4 (send on a dead connection threw): session mode marks the link Down instead. B5 (blocking `send_all`, up to 5 s):
both ends use `BufferedConn`, never block, and drop a peer whose queue passes `max_queued`. B6 (exchange left the
linger loop at the first moment with no session): it now waits for a 0.5 s quiet period with no order sessions and no
recovery clients. B8 (arbiter): the gap wait is a hard bound per held tick, and implausible seqs are dropped. B7 (one
RNG shared by both lines) is unchanged.

## 15. Pre-trade risk (upgrade Phase 4)

Broker-style pre-trade controls, simulated. They follow common practice but are not any exchange's, broker's or
regulator's rule set, and nothing here is certified.

```
Strategy ──intent──> RiskEngine::check_and_reserve ──Pass + reservation id──> Execution ──> OMS (assigns the id) ──> gateway
                         ^   every limit, then the reservation, in one call                       │
                         └──────── sync(reservation, the OMS's order) after every applied report ─┘
```

One `RiskEngine` is one account. By default each pipeline owns one (limits per algo per day, as before Phase 4);
`Pipeline(strategy, RiskEngine&, gateway)` lets several pipelines share one account.

### Controls, in the order they are checked (the first failure is the reason)

| # | check | code | logged value / limit |
|---|---|---|---|
| 1 | kill switch: tripped, or tripping now on loss / drawdown | `KillSwitch` | P&L / −max_loss, or drawdown / max |
| 2 | the order: qty > 0, a limit order has a price | `InvalidOrder` | qty |
| 3 | market data: feed marked stale, or tick older than `max_md_age_ns`; a valid two-sided market with a last trade; bid < ask | `StaleMarketData`, `NoMarket`, `CrossedMarket` | age / max, bid / ask |
| 4 | child quantity | `OrderQtyTooLarge` | qty / max |
| 5 | price collar: \|px − last\| × 10,000 ≤ collar_bps × last; px = the limit, or the touch for a market order | `PriceCollar` | bps / collar |
| 6 | order notional: qty × valuation price (below) | `NotionalTooLarge` | notional / max |
| 7 | parent order: registered, same side, filled + working + this child ≤ parent qty | `ParentUnknown`, `ParentSideMismatch`, `ParentQtyExceeded` | total / parent qty |
| 8 | worst case if every working order on this side fills: position + working buys + qty ≤ max_long; working sells + qty − position ≤ max_short | `LongLimit`, `ShortLimit` | worst / max |
| 9 | gross: \|position\| × last + working notional of both sides + this order ≤ max_gross | `GrossExposure` | gross / max |
| 10 | live orders (including pending and uncertain) < max | `OpenOrderLimit` | count / max |
| 11 | approvals in the last `rate_window_ns` (market clock) < max | `RateLimit` | count / max |
| – | any 64-bit overflow along the way | `Overflow` | refused, never wrapped (P4 for risk) |

Valuation price: a market order at the touch (ask / bid); a buy limit at its limit (it cannot pay more); a sell
limit at max(limit, bid) (B3: a marketable sell trades at the bid or better, not at its limit); a pending replace
at max(old, new). Checks 1–3 come first in the same order as before Phase 4, so earlier runs' counters reproduce.

What is never blocked: cancels (no risk check at all); a replace that adds neither quantity nor notional (passes
with the kill switch tripped or stale data); an order on the side that *reduces* the position is judged only by
the side it increases. Registering a parent larger than `max_parent_qty` is refused, and every child of it then
fails `ParentUnknown`.

### Reservation lifecycle

| event | reservation | position / P&L |
|---|---|---|
| approval (`check_and_reserve`) | + qty at the valuation price, before the order is sent | – |
| fill, partial or full | − fill qty | ± fill qty, exact notional |
| PENDING_CANCEL | unchanged: it can still fill | – |
| replace approved (`check_and_reserve_replace`, before the request is sent) | max(old, new leaves) at max(old, new) price | – |
| REPLACED / replace rejected | new terms / old terms | – |
| CANCELLED or REJECTED from the exchange; FILLED | released | – |
| link lost → UNCERTAIN | unchanged (worst case) | – |
| STATUS NOT_RECEIVED → REJECTED | released | – |
| duplicate or late report | nothing: the OMS drops it, `sync` sees no change, a released reservation ignores `sync` | – |
| journal restore | `adopt()`: fills and live reservations taken as they are, unchecked | fills counted |

**Why risk follows the OMS instead of reading reports itself.** The OMS already has the lifecycle rules, ExecID
duplicate detection and anomaly handling (§5). `sync()` takes the OMS's result for the order (cum qty, cum
notional, reservation, terminal or not) and applies only the difference from what it saw last, so it is
idempotent. A second state machine in risk would be a second chance to disagree. Invariant checked in the tests:
risk's reserved quantity per side equals the OMS's open quantity, and the positions are equal.

**P&L for the loss limits** is `sells − buys + position × last`: linear in the fills, so it does not depend on the
cost-basis convention and adds up across strategies sharing an account. For one pipeline it equals the OMS's
realised + unrealised P&L.

### Atomic check-and-reserve, and over-execution

- `check_and_reserve` is one function: nothing can approve without reserving or reserve without approving, and
  the reservation exists before Execution sends. Two intents, one after the other, see each other.
- The programs are single-threaded, so the call is atomic because one thread owns the engine. Several pipelines in
  one thread may share an engine (test `two_pipelines_share_one_account`: two strategies allowed 3,000 shares each
  on a 5,000-share account end at 2,500 + 2,500).
- Callers on several threads use `ConcurrentRiskEngine`: one `std::mutex` around every operation. **Atomics alone
  are not enough** because one decision reads about eight values (position, working buys and sells and their
  notional, parent totals, open count, the rate ring) and writes about six. Each atomic is consistent on its own,
  not with the others. Check-then-act on an atomic lets two threads both pass before either adds; a CAS loop fixes
  one counter but not two limits at once (a second CAS that fails must undo the first after others may have
  acted on it). `test_atomics_alone_are_not_enough` replays both interleavings deterministically. `bench_risk`
  shows them with real threads. The usual low-latency alternative to a lock is a single writer: one thread owns
  the account and the others send it requests through a queue.
- ThreadSanitizer (`-DOMS_TSAN=ON`) finds no data race in `test_risk`. It would not flag the naive atomic version
  either: that has no *data race* (every access is atomic), only a *race condition* in the logic.
- Over-execution defences, in layers: (1) the strategy counts filled + working; (2) the parent check catches a
  strategy that does not (`parent_check_prevents_over_execution`: a strategy that forgets its working orders, on
  a link with a 3-tick delay, buys more than its 1,000-share parent without the check and exactly 1,000 with it);
  (3) reservations stay through pending cancels and uncertain orders; (4) nothing is resent after a reconnect
  (Phase 3); (5) the exchange refuses a repeated ClOrdID (Phase 3).

### Kill switch

Trips on total P&L ≤ −max_loss, on a drawdown from the peak P&L ≥ max_drawdown (both evaluated at every
risk-increasing decision, so between decisions they are not watched), or by hand. It latches: a recovering P&L
does not clear it. `reset_kill_switch(reason)` needs a non-empty reason and is not an override: if the loss limit
is still breached, the next check trips it again. With `--risk-state FILE` the state is persisted: written on
every trip and reset as a temporary file, `fsync`, `rename`, then `fsync` of the directory, so a crash leaves the
old or the new state and never half a file. It is read when each pipeline starts: a missing file is a clean start,
an unparsable one counts as tripped (fail closed) and is left untouched as evidence. `mini_oms --trip-kill-switch
WHY` and `--reset-kill-switch WHY` are the operator commands. The kill switch blocks new orders only; it does not
cancel working orders (limitation).

### Decision log

Every new-order and replace decision (pass or refusal, with the measured value and the limit that decided), parent
registrations, restores (`adopt`), trips and resets: a 64-byte trivially copyable record in a ring allocated at
construction (1,024 per engine by default; when full the oldest is overwritten and `dropped()` counts it). Written
as CSV by `--risk-log FILE` at the end of each day, off the hot path. It is an engineering audit trail, not a
regulatory one: it is in memory until written, and nothing chains or signs the records.

### Data structures

| what | container | why |
|---|---|---|
| reservations | `std::vector<Reservation>` indexed by id − 1, pre-faulted by `reserve()` | O(1) lookup, no hashing, no node per order |
| parents | `std::vector<Parent>` indexed by id − 1 | a handful per day |
| rate window | ring of the last N approval times (`std::vector`, size N) | O(1): the oldest is where the next write goes |
| decision log | ring of 64-byte records | one cache line per record, no allocation, no formatting on the hot path |
| account totals | plain integers in `RiskExposure` | updated by difference on every change, recomputed only by `check_invariants()` |

### Measured (details in `results/analysis.md`)

Paired against the Phase 3 build, in-process: risk stage p50 40 → 111 ns (touch) and 40 → 120 ns (book), p99 70 → 286
and 75 → 616 ns; tick-to-trade p50 +75 / +81 ns. Attribution (variant builds): the log write ~15 ns, peak tracking
~10–30 ns, the rest the extra checks and the reservation write. Prefetching the next slots was tried: −9 ns at p50,
within the noise, not adopted.

## 16. Multithreaded mode (upgrade Phase 5, `--threads mt`)

The single-threaded loop stays the default and the benchmark baseline (`--threads st`). `--threads mt` runs the
same TWAP/VWAP work (`ThreadedSession`, `threaded_session.h/.cpp`) on five threads that each own their state and
talk only through bounded single-producer single-consumer rings (`spsc_ring.h`). Local simulation only: nothing
here is a claim about how an exchange-connected system must be built.

```
 [md-rx]     UDP sockets, or the CSV replayed at --pace-tps          owns: sockets (MdReceiver), the replay clock
    │ ring 1  MdMsg: packet bytes + rx time, or a tick
 [feed]      MdSequencer (A/B arbitration, recovery), FeedHandler,    owns: arbiter, recovery, FeedHandler, the day's
    │        day boundaries, the day's schedules from history               history and DayPlan (schedules, benchmarks)
    │ ring 2  MarketMsg: tick + MarketState + stale flag | DayStart(plan) | DayEnd | Stop
 [strategy]  TWAP/VWAP decisions                                     owns: the ScheduleStrategy objects
    │ ring 3  MarketMsg + one optional intent per algo                       ▲
 [oms]       Pipeline::on_decided: risk + OMS + execution             │ SeqLock per algo: {generation, intents
    │        the ONLY writer of risk and OMS state                    │  processed, PositionView} (never blocks)
    │ ring 4  GatewayCmd: open/close slot, order, cancel, replace, reserve, status, marker, stop
    │   ▲ ring 5  GatewayEvent: report, link change, done count, marker ack
 [gateway]   the real gateways: ExchangeSim / BookGateway (shared MatchingEngine) / TcpOrderGateway
```

### Why every ring is genuinely SPSC

Each ring has one producer thread and one consumer thread for its whole life, fixed at construction: ring 1
md → feed, 2 feed → strategy, 3 strategy → oms, 4 oms → gateway, 5 gateway → oms. Both pipelines (TWAP, VWAP) share
rings 3–5 but are tagged with a slot number, so no second producer appears. The one subtle case:
`GatewayPort::push` (OMS thread) drains ring 5 while ring 4 is full. That is still the OMS thread consuming its own
ring, not a second consumer. Where a topology is not SPSC (the strategy needs the OMS's state, the OMS needs the
strategy's output), it is not forced into a ring: the reverse direction is a SeqLock (below).

### Ring (`SpscRing<T, Align>`)

Power-of-two capacity, allocated once. `tail_` counts pushes and `head_` counts pops; both are 64-bit and only
grow (slot = index & mask; empty: head == tail; full: tail − head == capacity, so no slot is wasted). The
producer writes the slot, then `tail_.store(release)`; the consumer `tail_.load(acquire)`, then reads the slot. The
same pair on `head_` stops a slot being overwritten while it is read. Each side caches the other side's index and
re-reads it only when the cache says full / empty. Producer fields, consumer fields and read-only fields sit on
separate 64-byte lines. `T` must be trivially copyable: messages are copied by value, nothing is destroyed in the
ring. Push and pop are wait-free (a bounded number of steps whatever the other thread does); full and empty are
reported, not waited for: the caller's wait policy decides. Wraparound is tested with indices started near 2^64.

### Feedback without a cycle (`SeqLock<T>`)

The strategy decides from the position view (filled + open quantity). A ring from the OMS back to the strategy
would close a cycle strategy → oms → strategy: with both rings full each thread would wait for the other forever.
Instead the OMS publishes the newest view into a SeqLock per algo (writer never waits; a reader retries only while
a write is in progress). The view carries how many intents the OMS has processed; the strategy adds the intents it
sent beyond that to the open quantity, so it never sends the same child twice. Exact for TWAP/VWAP, which use only
filled + open. A report that changes open quantity without a fill (an IOC remainder the book cancels) reaches the
strategy a tick or more late in free-running mode: one reason free-running book runs can differ.

The OMS ⇄ gateway pair is a cycle too (commands one way, reports back). It is broken on the OMS side: while ring 4
is full, `GatewayPort::push` keeps taking events off ring 5 into a per-slot inbox (`stashed_events`), so the
gateway thread can always make progress; the inbox is applied later, in order.

### Wait policies (`--wait spin|yield|block`) and the doorbell

| policy | idle consumer | full ring (producer) | costs |
|---|---|---|---|
| spin | `cpu_relax()` (PAUSE) | PAUSE, then after 1 M tries sleep 20 µs | a core per thread, always |
| yield (default) | `sched_yield()` | yield | a core per thread when others want it; fair to them |
| block | `poll()` on its eventfd doorbell (+ sockets), ≤ 100 ms | 64 yields, then 20 µs sleeps | a wake-up (~30 µs here) per hand-off |

Lost wake-up protocol (`Doorbell`): the consumer sets `sleeping`, issues a seq_cst fence, re-checks the ring, and
only then sleeps; the producer pushes, issues a seq_cst fence, and rings if `sleeping` is set. Without the two
fences each side could miss the other's write (store-load reordering) and the consumer could sleep on a non-empty
ring. The 100 ms timeout is a safety net, not part of the protocol; `test_spsc_ring` checks 20,000 sleeps/wakes
finish without relying on it.

### Backpressure and overflow

| ring | when full | dropped? |
|---|---|---|
| 1 md → feed | the md thread waits; the kernel's socket buffer absorbs the burst (UDP), the replay simply pauses (file) | no; a UDP drop by the kernel would show as a gap and go through A/B / recovery, and is counted |
| 2 feed → strategy, 3 strategy → oms | producer waits | no |
| 4 oms → gateway | OMS waits, draining ring 5 meanwhile (cycle breaker) | no: order intents are never discarded |
| 5 gateway → oms | gateway waits; the OMS always drains | no: execution reports are never discarded |

Every wait checks the abort flag. `full (wait)` and `high-water` per ring are printed after a run.

### Startup, shutdown, errors

Rings, doorbells, latency recorders (per thread, only the stages that thread records) and UDP sockets are created
before any thread starts (`open_network` binds the sockets before "waiting for market data" is printed). Threads
start in pipeline order (`StageThread`: optional pinning `--cpus a,b,c,d,e`, a name for `top -H`, per-thread CPU
time). Normal shutdown is in-band: after the last tick a Stop message follows the data through every ring, so every
queue is drained in order and each thread exits when it has handled Stop. An exception on any thread is caught,
the first one kept, the abort flag set and every doorbell rung; every loop and every wait then throws
`StageAborted`, all threads are joined, and the caller gets the original exception. No `std::jthread` (C++20): a
`std::atomic<bool>` stop/abort flag is the C++17 cooperative-stop mechanism.

### Determinism

| mode | results |
|---|---|
| `--threads mt --lockstep` | identical to `--threads st` (all output files, every policy, 1,024- and 2-slot rings). The feed waits before each tick until the OMS has processed the previous one and every report it caused (a Marker per tick through ring 4, answered by MarkerAck through ring 5). A correctness mode: ~25× lower throughput |
| `--threads mt`, consumers keeping up | identical in the runs measured (touch; book paced at 2,000/s). Not guaranteed |
| `--threads mt`, overloaded | results depend on scheduling: orders pile up in flight and the open-order limit refuses some (§15), the strategy sees reports later |

Day boundaries need no global pause: DayStart / DayEnd travel in order with the ticks and each thread handles them
when it reaches them. The simulator sees ticks and orders in exactly the single-threaded order (one OMS thread,
one ring).

### Found while building it

- Lockstep could stall forever under yield (and slowly under block): the day-end settle consumed the MarkerAck
  inside the pipeline, and the OMS loop checked for it only after its own top-level pump found work. Fixed: checked
  on every pass. Spin never hit it (the ack always arrived first).
- Two-process runs lost the first ~666 ticks in some multithreaded `--latency` runs. The test script starts the
  exchange 0.5 s after `mini_oms`; the multithreaded constructor first allocated and zeroed latency recorders for
  every stage on every thread (~120 MB), and only then were the UDP sockets bound, so (most likely) the first packets
  went to a port nobody had bound yet. The kernel's RcvbufErrors counter stayed 0, which fits: such packets count as
  NoPorts, which the first script did not read, so the cause is inferred, not observed. Fixed: sockets bound in `open_network` before the "waiting" message, recorders allocated
  per stage mask when the threads start; 0 lost in 48 network runs since.

### Metrics

After a `--threads mt` run: per thread CPU ms, wall ms, busy %, pinned CPU; per ring capacity, messages, full
events, high-water mark, consumer sleeps and doorbell rings; late events (reports for a pipeline already closed),
stashed events, seqlock retries; `--perf` adds ticks/s and process CPU (cores). Queue waits are latency stages
(`queue X -> Y`), so a queue's delay is measured in the same percentiles as the work.

## 17. Multi-instrument, multi-client desk (upgrade Phase 6, `./build/desk`)

A second program, `desk`, trades many instruments for many client accounts at once. The single-instrument
programs (`mini_oms`, `exchange`) are unchanged and still reproduce the Phase 0 / Phase 1 outputs byte for byte.
Everything runs in one process: the exchange side (matching engines, publisher, snapshot service) is simulated
in-process, as in `--fill-model book`.

**Genuine vs synthetic data.** The only real market data is `data/RELIANCE_1m.csv`. A desk run includes one real
RELIANCE day as instrument 1 (`origin = historical`) unless `--no-historical`; every other instrument is
**synthetic** (`synthetic_md.h`: a seeded random walk on the tick grid, made-up spreads and volumes, Zipf-skewed
rates). Every report line says how many of each. The scaling benchmark uses synthetic instruments only.

```
 workload: one channel of MdPacketV2 updates, time-ordered (channel_seq), each with its instrument's own seq
     │  (every shard reads the whole channel and keeps its own instruments)
     ▼
 DeskShard k (owns instrument i  <=>  (i - 1) % K == k)                                 one thread each when sharded
   exchange side:  MatchingEngine per owned instrument (synthetic depth), SymbolPublisher, SnapshotService
   loss injection: channel_drops(seed, channel_seq)  (a pure function: same packets lost for any K)
   client side:    MultiFeedHandler  -> per-instrument MarketState, subscriptions, symbol-seq recovery
                   parents on instrument i: ScheduleStrategy (TWAP) + OMS + exchange session each
                   PositionLedger per (client, instrument) from the fills the OMSs accepted
     │ RiskRequest {Check | Sync | Done}            ▲ RiskReply {decision}
     │ SPSC ring per shard (blocking push)          │ SPSC ring per shard (sized never to fill)
     ▼                                              │
 AccountRisk   one owner: inline (single-threaded), or the risk thread (sharded)
   per client:            gross / long / short notional over all its instruments, open orders, rate, loss -> kill
   per (client, instr.):  a full Phase 4 RiskEngine (child size, notional, collar, stale data, parent orders,
                          long/short shares, open orders, reservations through the order lifecycle)
```

### Identifiers

| id | type | scope | assigned by |
|---|---|---|---|
| `InstrumentId` | `uint32` 1..N | the instrument master | `InstrumentMaster::add` (dense, in order) |
| `ClientId` | `uint32` 1..C | account | `AccountRisk::add_account` |
| `PairId` | `uint32` | one (client, instrument) | `AccountRisk::pair`, at set-up |
| parent index | `uint32` | the desk (shard + slot) | `Desk::add_parent` |
| `ParentId` | `uint32` | within its pair's RiskEngine | `RiskEngine::register_parent` |
| child `OrderId` | `uint64` | the parent's OMS = its exchange session | `OMS::on_new_order` |

Parent → child: a parent's children are exactly the orders in its own OMS, sent on its own exchange session, and
reserved against its `ParentId` in the pair engine (so the Phase 4 parent check still stops over-execution).

### Data structures (hot path in bold)

| structure | container | per-operation cost |
|---|---|---|
| instrument master | `vector<Instrument>` by id; `unordered_map<string, id>` | **valid / find O(1)**; symbol lookup at set-up only |
| per-instrument feed state | `vector<Sym>` by id; recovery buffer `vector<Tick>` reserved at subscribe | **O(1) per packet**; bounded buffer |
| matching engines | `vector<unique_ptr<MatchingEngine>>` by (id - 1) / K | Phase 1 costs per order |
| parents of an instrument | `vector<vector<slot>>` by id | **O(parents on that instrument) per update** |
| account totals | incremental per account, each pair's contribution cached | **check O(1)**: no loop over the account's instruments |
| ledger | `vector<PositionLedger>` by `PairId` | **O(1) per fill** |
| (client, instrument) → pair | `unordered_map<uint64, PairId>` | set-up only; parents carry their `PairId` |

### Market data: protocol v2 and per-instrument recovery (`multi_md.h`)

`MdPacketV2` (60 bytes) = version-1 header (magic, **version 2**, type) + instrument id + channel seq + the
44-byte Tick, whose `seq` is now the instrument's own sequence. A v1 decoder rejects v2 packets (length and
version) and `decode_md_v2` rejects v1, so the versions cannot be confused. The channel seq shows *that* packets
were lost; the instrument seq shows *whose*.

```
 Unsubscribed --subscribe--> Waiting --seq 1--> Live <---------------- snapshot joins the buffer
                                │                 │ seq gap (or first seq > 1)        ▲
                                └─────────────────┴──> Recovering: valid = false, ────┘
                                                       snapshot requested, later updates buffered
                                                       buffer overflow / another loss  -> request again
                                                       max_attempts reached            -> Stale
 Stale: data not used (valid = false), updates counted only; reset() -> Recovering
```

The snapshot is taken when requested and delivered `snapshot_delay` packets later, so the updates that arrive
meanwhile are newer and are replayed on top; updates the snapshot already contains are dropped. Only the
instrument that lost data stops trading; risk refuses its orders (`stale_market_data` / `no_market`) while it
recovers. A **sparse** instrument notices a loss only at its next update (nothing tells it sooner): a known
limitation, see the roadmap.

### Account risk: the atomic check (`account_risk.h`)

`AccountRisk::check_and_reserve` on the single owner thread: (1) account kill switch; re-mark this pair at the
current trade price; loss limit → trip; (2) value the order exactly as the pair engine will
(`RiskEngine::reservation_px`, made public for this); (3) projected account gross / long / short notional, open
orders, rate; (4) the pair RiskEngine checks **and reserves**; (5) the account totals take the reservation.
No other code touches `AccountRisk` between (1) and (5), so orders on different instruments are decided one after
another against one running total: they cannot each pass and together exceed the limit. `peak_gross` is recorded
right after each approval, and every test checks it never exceeds the limit.

Marks: each pair is valued at its own last risk-event mark. A price move on an instrument with no risk event does
not re-value the account until that instrument's next check or sync (documented limitation).

### Sharding (`--threads mt --shards K`)

- **Partition**: instrument `i` belongs to shard `(i - 1) % K`, with its engine, feed state, parents, OMSs and
  ledger rows. Nothing a shard owns is touched by another thread.
- **Risk stays central**: one risk thread owns `AccountRisk`. A shard sends `Check` (intent + its MarketState) and
  `Sync` (the OMS's view of an order after each report) over its own SPSC ring; the risk thread answers `Check` on
  the shard's reply ring. Every ring has one producer and one consumer for its whole life.
- **One request in flight per parent**: a parent whose decision is outstanding skips its strategy, so it can never
  send more than its schedule allows while waiting.
- **Backpressure, nothing dropped**: the request push spins when the ring is full. The reply ring holds
  `parents + 16` replies and a shard has at most one outstanding check per parent, so the risk thread never
  blocks, always drains the request ring again, and no cycle can deadlock.
- **Fairness**: the risk thread serves shards round robin, at most 64 requests per shard per pass.
- **Shutdown**: each shard, after its last packet, waits for its outstanding decisions, then sends `Done`; the risk
  thread stops after `Done` from every shard. An error on any thread sets an abort flag that every wait loop checks;
  the first real error is rethrown after all threads are joined.
- **Determinism**: single-threaded runs repeat exactly. `--lockstep` (a shard waits for its decisions before the
  next packet) reproduces the single-threaded results exactly **when no account-level limit binds**: per-pair state
  lives on one shard, and only binding account limits make the order of decisions across shards matter. Free-running
  results depend on timing (a decision arrives a few packets later); the invariants hold in every mode.

### Checks after every run (`Desk::check_invariants`)

For every (client, instrument): ledger position == sum of its parents' OMS positions == the pair RiskEngine's
position, and ledger fill count == OMS fill count; no parent over-filled; every OMS internally consistent; every
account total == the sum of its pairs; gross and open orders at approval within the limits.

### Measured (results/analysis.md, 4-vCPU VM, synthetic instruments)

Single thread 548k–868k packets/s (falls with instrument count as per-instrument state leaves cache); 3 shards
1.19–1.49M with ≥ 10 instruments, 13% slower than single-threaded with 1. Paced p99 tick-to-send 74–410 µs single
threaded vs milliseconds sharded (descheduled threads on shared vCPUs). About 155 KB per instrument with two parents.
Request rings ≤ 733 / 1,024, never full. Bottlenecks: the single risk thread, every shard decoding the whole channel,
per-update fan-out to parents, fixed per-instrument memory, one risk round trip per child. Further partitioning
that keeps risk exact (risk sharded by account, or credit allocation): docs/INTERVIEW.md, Phase 6.

## 18. Execution algorithms: POV, iceberg, passive (upgrade Phase 7)

**Simulated.** Every fill comes from the simulator's model: one historical 1-minute bar per tick and synthetic
depth (§13). The algorithms are real logic; their results describe that model, not NSE.

### Strategy framework

```
              MarketState (this tick, totals so far)   PositionView (filled, reserved)
                          |                                    |
Pipeline::on_tick --> manage(m, OrderControl&) ---------> cancel / replace / order(id)   (Phase 7 strategies only)
                  --> on_market(m, p) -> optional<OrderIntent> --> risk check_and_reserve --> Execution::send
                  --> on_sent(id, intent)                          (only after risk passed and it was sent)
```

- `Strategy` stays one virtual interface; the Phase 7 hooks (`manages_orders`, `manage`, `on_sent`) have no-op
  defaults, so TWAP / VWAP / periodic are untouched, and the hot path gains one virtual call returning `false`.
- `OrderControl` is a narrow capability interface (cancel, replace, look up an order) that `Pipeline`
  implements. A strategy never sees the OMS, the gateway or risk; replace goes through risk like any order.
- Only a single-threaded pipeline calls the hooks. In `--threads mt` the strategy runs on a different thread from
  the OMS, so `ThreadedSession` refuses Phase 7 algos instead of racing.
- `plan_run` is the factory: one `unique_ptr<Strategy>` per algo per day, built from `AlgoConfig` via
  `ParentOrder` (window, qty, max child, limit, urgency, tick) plus each algo's own parameter struct.

| algo | state it keeps | per tick | sends |
|---|---|---|---|
| POV | volume at window start, external volume before / in the final window | target from printed volume, minus filled + open | market, or IOC at the parent limit |
| Iceberg | current child id, quantity filled by finished children, pending amend | replenish when the child is done; apply amend; optional re-peg | one DAY limit child at a time |
| Passive | passive child id and leaves, counters | re-price the child; cross the shortfall beyond the tolerance; final window: cancel and take | DAY limit child, market when behind |

All arithmetic is integer: paise, shares, basis points (POV `ext * r / (10,000 - r)`, rounded down so it never
over-participates), ppm for profile shares.

### Fill rule for resting orders (`BookConfig::passive_fill`, `--passive-fill`)

`at` (the Phase 1 rule, default): a resting buy at X fills when the next tick's synthetic ask is ≤ X.
`through`: only when it is < X. In that mode a synthetic sell may trade only with bids strictly above its price,
and it does not rest at a price where a participant's bid still rests; the book would be locked. The unknown real
queue ahead is assumed to absorb that level (`synthetic_withheld` counts these). Orders that take liquidity are
not affected.

### Look-ahead (what a decision may know)

- The replay hands over one tick at a time: `on_market` and `manage` see only the current `MarketState`
  (cumulative totals so far) and the strategy's own orders. No strategy holds the day's tick vector.
- VWAP profiles are built from **whole earlier days** (`history`); the day being traded is not passed in.
- `--bar-stamp close` stamps each bar at its end (open + 60 s): a decision "at 09:30" uses only bars that ended by
  09:30. The default (open) keeps earlier results byte-identical. It only relabels times: the order of events
  is the same, so no decision ever used a later bar. The effect is on window membership and bucket edges.
- Benchmarks (market VWAP, arrival, the volume-tracking gap) use the whole day and are computed after the day closes.
- `test_exec_algos` replays a day twice, once with every tick after 12:00 changed (prices +Rs 5, volumes ×3),
  and requires every fill before 12:00 to be identical, for all five algos.

### Metrics (`algo_metrics.csv`, written when a Phase 7 algo runs or with `--metrics 1`)

Completion, cost vs market VWAP and vs arrival (filled shares), participation = filled / (window volume +
filled), orders, fills, quantity filled by resting (DAY limit) orders, cancel and replace requests, and the
volume-tracking gap: the mean over bucket ends of |our filled share of the parent − the market's share of its
window volume|. `tools/phase7_summary.py` recomputes each of these from the fills and the bars CSV, adds the
shortfall vs arrival with unfilled shares charged at the window's last price, and fails on any mismatch.


## 19. Transaction cost analysis and simulation models (upgrade Phase 8)

Phase 8 adds a reproducible evaluation pipeline in Python (`tools/tca.py`, configured by `tools/tca_config.json`)
and the C++ model switches it drives. Results: `results/phase8/` and the Phase 8 section of `results/analysis.md`.

### What is observed and what is modelled

| | source | where it is set |
|---|---|---|
| prices, volumes per minute | **observed**: `data/RELIANCE_1m.csv` | – |
| bid / ask | model: close ± half spread, optionally widened by the bar's range | `--half-spread`, `--spread-range-pct` (`SpreadModel`) |
| liquidity, partial fills | model: synthetic depth levels sized from bar volume (Phase 1) | `--depth-levels/-bps/-min` |
| order latency | model: requests reach the exchange N bars later | `--order-delay-ticks` (`DelayedGateway`) |
| market impact | model: net taking flow moves later quotes, decaying | `--impact-bps`, `--impact-decay-pct` |
| passive queue position | model: trade-through only, or a seeded chance at the touch | `--passive-fill`, `--touch-fill-pct` |
| fees | model: illustrative Indian delivery charges, in Python | `tca_config.json` `fees` |
| scenarios other than `historical` | **synthetic**: transforms / resamples of the observed bars | `tca_config.json` `scenarios` |

### C++ additions (all default to the earlier behaviour; every earlier checksum still matches)

- **`SpreadModel`** (`csv_loader.h`): `half = max(half_spread, ceil_to_tick((high − low) × range_pct / 200))`.
- **`DelayedGateway`** (`delayed_gateway.h`): a decorator over any `OrderGateway`. New / cancel / replace requests
  wait in a `std::deque` with a due tick and are released, in order, after the inner gateway has seen that tick.
  Delay 0 passes straight through. In-process (`--orders sim --threads st`) only.
- **Impact** (`MatchingEngine`): taker quantity against synthetic depth accumulates in `flow_` (+ buys, − sells).
  At each tick `impact = impact × decay + bps × flow / volume × 100 × price`, in milli-paise, rounded to the
  nearest tick and added to both synthetic sides. 128-bit intermediate, capped at ±50% of the price; reset daily.
- **Touch fills**: under `through`, a resting order whose price the opposite side reaches exactly trades with
  probability `touch_fill_pct`, decided by a hash of (sequence, price, side): reproducible, no RNG state.
- **Walk-forward POV rate** (`--pov-rate-bps 0`): rate = parent / (median earlier-day window volume + parent),
  rounded up; the first day (no history) is skipped, as VWAP's is.
- **Logs** for reconciliation (with `--metrics 1` or a Phase 7 algo): `orders_<algo>.csv` (every child: qty,
  limit, cumulative quantity and notional, final status, creation time), `schedule_<algo>.csv` (the target the
  strategy used), extra `algo_metrics.csv` columns (risk rejects, exchange cancels, anomalies, unsettled, POV
  rate); `--latency-samples F` writes every latency sample.

### The Python pipeline (`tools/tca.py prepare | run | analyze | all`)

1. **prepare**: writes the synthetic scenarios (seeded) and a run plan: every experiment × algo, each algo alone.
   Rising / falling / sideways replace each day's straight-line trend and keep the deviations; high volatility
   scales the deviations (bar ranges too); low liquidity scales volume and thins the depth; volume spikes multiply
   random 10-minute windows; `bootstrap_30d` builds 30 days from 15-minute blocks of the real days. Every bar is
   checked: OHLC order, 5-paise grid, volume ≥ 0. Sensitivity runs change one model on the observed bars.
2. **run**: one shell script (`results/phase8/runs.sh`, WSL on Windows), 4 runs in parallel, then one serial
   latency run per algo.
3. **analyze**: recomputes every metric from the raw fills, orders and bars, never from the C++ summaries, then
   reconciles (exit 1 on any mismatch): fills vs each order's cumulative quantity and notional; filled quantity,
   fills, orders, participation, tracking gap and costs vs `algo_metrics.csv`; each schedule and POV rate vs a
   walk-forward recompute from earlier days; a repeat run byte-identical; and a run with the last day removed
   giving identical results for the earlier days (no look-ahead).

Statistics: per experiment, the days every algo traded; paired differences vs TWAP per day; 95% percentile
bootstrap CI of the mean (10,000 resamples); two-sided sign-flip permutation test (exact up to 16 days); Holm
correction over the experiment's 8 comparisons. With 6 days the smallest possible p is 2/64 = 0.031, which can
never survive Holm over 8 comparisons; the summary says so instead of ranking.

Tests: `test_tca_models` (C++: delay, impact incl. the cap, touch probability, spread model, POV calibration and
logs) and `tests/python/test_tca.py` (scenario transforms keep OHLC and the grid and are seeded, shortfall with
opportunity cost, cost decomposition, fees, walk-forward schedule and rate, permutation test, Holm, bootstrap).

## 20. Performance engineering (upgrade Phase 9)

Profiling, investigations and every measurement: [PERFORMANCE.md](PERFORMANCE.md). What changed in the code:

- **Order journal** (`journal.h/.cpp`): records are copied into a `MAP_SHARED` mapping of the file instead of one
  `write()` each. The file grows by `posix_fallocate` (1 MiB, then doubling), every new page is touched at growth,
  and the destructor cuts the file to its records. The format and the durability policy are unchanged (page cache:
  survives a process crash; `FsyncPolicy::Always` now `msync`s the record's pages). A crashed writer leaves a zero
  tail, which `replay_journal` and the constructor do not count as torn.
- **Wait options**: `wait_until_ns(t, spin)` (`--pace-wait spin`: busy-wait between paced ticks, both thread modes)
  and `MdReceiver::set_busy_poll` (`--rx-wait spin`: zero-timeout `poll()` once data flows, single-threaded UDP).
  Defaults unchanged.
- **Experiment knob**: `MINI_OMS_TCP_NAGLE=1` (environment, read once) leaves Nagle on in `set_nodelay`. Only for
  `tools/phase9_experiments.sh`.
- **Correctness**: `MdSequencer::on_packet` copies `p.tick.seq` before `std::max` (a reference to a packed field is
  misaligned: UB found by UBSan). `-DOMS_ASAN=ON` builds everything with ASan + UBSan (`tools/asan_tests.sh`).
- **Tools**: `bench_hotpath` (per-component costs on a synthetic and the recorded tick stream),
  `tools/phase9_profile.sh` (perf stat / record, strace, time), `tools/phase9_experiments.sh` (one section per
  investigation), `tools/phase9_verify.sh` (regression, sanitizers, profile, paired, in sequence).

Not changed, with the measurement that decided it: the order book's level handling (level reuse was slower on the
recorded ticks), the UDP read loop (`recvmmsg` did not move the stage), `OrderBook::match`'s signature, compiler
flags, CPU affinity, `poll()` (2–4 descriptors).

## 21. Final integration and validation

What the final phase added to the code, and how every phase is now checked together.

**Day-end invariants in the programs.** Until now the OMS and risk invariant checkers ran only in the tests and
the desk. `close_run` (`session.cpp`, shared by the single-threaded and threaded sessions) now calls
`day_invariant_failure(pipeline, config)` when each pipeline's day closes, after `settle()`:

1. `OMS::check_invariants` (fills ↔ orders ↔ reservations ↔ position, §5);
2. `RiskEngine::check_invariants` (reservations ↔ exposure, parent filled + working ≤ parent, §15);
3. filled ≤ the parent quantity, and nothing traded on the other side;
4. peak worst-case long and short exposure (`peak_worst_long/short`, recorded at every change) ≤ their limits.

It is O(orders + fills) once per pipeline-day, off the hot path. The result is tallied in `DayBook::invariants`.
`--algo periodic` checks 1 and 2 (it has no parent). Output contract: when everything holds, **stdout is
unchanged** (the regression compares stdout byte for byte) and `invariants: ok (N pipeline-day(s) ...)` goes to
stderr. A failure prints `INVARIANTS BROKEN in k of N pipeline-day(s); first: <date algo: reason>` on stdout, and
`mini_oms` exits with status **3**. Peak gross exposure is not asserted: it is marked at the last price, so a price
move can raise it without any decision, and the pre-trade check is the documented control.

**Cross-process reconciliation** (`tools/check_two_process.py`, standard library only). For a two-process run with
`--journal`, the exchange's own totals (orders accepted, fills executed, participant shares) must equal the sum over
the OMS states rebuilt from every journal. That shows no order was accepted twice and no fill was counted twice or
lost. For the anonymous protocol, which cannot reconcile, the OMS may know *less* than the exchange, never more, and
any gap must be covered by orders it reports UNCERTAIN.

**`tools/final_validation.sh`** runs, in sequence (each check one PASS / FAIL line in `results/final/summary.txt`,
exit 1 on any failure):

| section | what |
|---|---|
| regression | three build types × every ctest suite, Phase 0 / Phase 1 byte-for-byte outputs, desk determinism (`phase6_regression.sh`) |
| integration | all five algos in both fill models, each run twice and compared file by file; conservative fill rules, sell side, a parent limit, order delay + impact, periodic, a 70-day repeat; journal replay of every pipeline == the run |
| risk | binding open-order limit, zero collar, loss kill switch tripped, persisted across a restart, reset by command, trading resumed |
| network | 12 two-process scenarios (loss, cuts, resting orders across cuts, multicast, snapshot fallback, stale feed, threads, anonymous), each reconciled across processes |
| concurrency | lockstep == single-threaded (both models); free-running spin / yield / block with 64-slot rings; paced |
| desk | 1 to 500 instruments single-threaded and sharded with loss; tight account limits with 2% loss and a 16-update recovery buffer |
| sanitizers | ASan + UBSan, TSan (`asan_tests.sh`, `tsan_tests.sh`) |
| bench | Release component benchmarks and the end-to-end latency profile (`phase9_profile.sh`) |

The TCA backtests (`python tools/tca.py all --out results/final/tca`) need pandas and run from Windows or any
Python environment with `requirements.txt` installed; they reconcile every metric against the C++ logs.
`tools/demo.sh` is the short version for a first look: build, tests, and four demonstrations.
