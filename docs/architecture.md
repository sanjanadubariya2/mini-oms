# mini_oms architecture

Phase 0 audit baseline (commit `21df30e`), updated for upgrade Phase 1 (shared limit order book). This is a **local simulator**: it replays
historical 1-minute bars, and the "exchange" is a program in this repository. Nothing here
connects to a real market, and no behaviour below should be read as how NSE/BSE actually work
unless it says so.

## 1. Processes

```
+------------- exchange process: ./build/exchange -------------------------+
|  CSV replay -> UDP publisher              TCP order server -> matching   |
|                     |                       (one session per connection) |
|                     +--- each tick ---> MatchingEngine: ONE shared book  |
|                                          (--fill-model book, default)    |
|                                        or ExchangeSim per session (touch)|
+-------+-------------------------------------------------^----------+-----+
        | UDP, lines A + B                                | NewOrder | ACK / FILL / CANCELLED / REJECT
        v                                                 |          v
+-------+----- mini_oms process: ./build/mini_oms --------+----------+-----+
|  [1] Feed Handler -> [2] Strategy -> [3] Risk -> [4] Execution     |     |
|     A/B arbitration   TWAP / VWAP     limits,                      |     |
|     gap detection     schedule        kill switch                  v     |
|                           ^                                    [5] OMS   |
|                           +- position, open orders, fills ---------+     |
+--------------------------------------------------------------------------+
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

## 2. Component map

| Component | Header | Source | Responsibility |
|---|---|---|---|
| Core types | `types.h` | – | `Price`/`Qty` (int64 paise/shares), `Tick` (packed, 44 B), `MarketState`, `OrderIntent`, `Order`, `ExecReport`, `Fill`, `PositionView` |
| CSV loader | `csv_loader.h` | `csv_loader.cpp` | Exact decimal → paise parsing, `load_bars_csv`, `bars_to_ticks` (synthetic ±5 paise spread) |
| Time helpers | `time_util.h` | – | IST date / seconds-of-day by integer arithmetic (no TZ database) |
| Clock | `clock.h` | – | `mono_ns()` = `steady_clock` (CLOCK_MONOTONIC via vDSO) |
| MD wire format | `md_protocol.h` | – | 48 B packet = 4 B header (magic, version, type) + `Tick`; `EndOfSession` control message |
| UDP sockets | `udp.h` | `udp.cpp` | RAII non-blocking UDP socket |
| MD publisher | `md_publisher.h` | `md_publisher.cpp` | Sends each tick on lines A/B, seeded random drop per line, `end_session` ×3 |
| MD receiver | `md_receiver.h` | `md_receiver.cpp` | `poll()` loop over line sockets + `PollHook` fds; stamps rx time; validates packets |
| Feed arbiter | `feed_arbiter.h` | `feed_arbiter.cpp` | A/B merge: in-order, once per seq; holds early ticks ≤10 ms (`std::map`); counts lost / dup |
| [1] Feed handler | `feed_handler.h` | `feed_handler.cpp` | Seq gaps / stale, price sanity, maintains `MarketState` (incl. running VWAP) |
| [2] Strategy | `strategy.h` | `strategy.cpp` | `Strategy` interface; `PeriodicStrategy` (Phase 2); `ScheduleStrategy` (TWAP/VWAP via cumulative schedule + catch-up) |
| Analytics | `analytics.h` | `analytics.cpp` | Day split, bucket volumes for VWAP profile, window benchmarks, `cost_bps` |
| [3] Risk | `risk.h` | `risk.cpp` | Order qty, notional, worst-case position (incl. open orders), latched kill switch on P&L |
| [4] Execution | `execution.h` | `execution.cpp` | Registers the order in the OMS, then `gateway.send_order` |
| Gateway interface | `gateway.h` | – | `OrderGateway`: `send_order`, `poll_reports`, `wait_for_reports`, `on_market_tick`, `fd` |
| [5] OMS | `oms.h` | `oms.cpp` | Order state machine, position, exact cost basis, realized/unrealized P&L, fill log |
| Pipeline | `pipeline.h` | `pipeline.cpp` | Wires boxes 1–5 for one strategy; latency instrumentation; `settle()` |
| Algo session | `session.h` | `session.cpp` | Per-day runner: builds TWAP/VWAP schedules, one `Pipeline` per algo per day, results/CSV output |
| Order-entry protocol | `order_protocol.h` | `order_protocol.cpp` | v2: `NewOrderMsg` 31 B, `ExecReportMsg` 46 B, `StreamDecoder` (length-prefixed reassembly) |
| Checked arithmetic | `checked.h` | – | `checked_mul` / `checked_add` (`__builtin_*_overflow`) |
| Pre-faulting | `prefault.h` | – | `prefault(vector, n)`: reserve + one volatile write per page |
| Order book | `order_book.h` | `order_book.cpp` | Price-time priority book: `pmr::map` levels, intrusive FIFO per level, generational order ids (§13) |
| Matching engine | `matching_engine.h` | `matching_engine.cpp` | `MatchingEngine` (validation, DAY/IOC/FOK, sessions, synthetic depth, reports), `BookConfig`, `FillModel`, `BookGateway` (in-process `OrderGateway`) |
| TCP sockets | `tcp.h` | `tcp.cpp` | RAII non-blocking TCP, `TCP_NODELAY`, `MSG_NOSIGNAL` |
| TCP gateway | `tcp_gateway.h` | `tcp_gateway.cpp` | `OrderGateway` over TCP (client side) |
| Touch fill model | `exchange_sim.h` | `exchange_sim.cpp` | `ExchangeSim`: fills at touch, rests non-crossing limits; also an in-process `OrderGateway`. The `touch` regression mode |
| Order server | `order_server.h` | `order_server.cpp` | TCP listener, one `Session` (socket + decoder) per connection; book mode: each session is a `MatchingEngine` session on one shared engine; touch mode: each session owns an `ExchangeSim`. Disconnect cancels the session's resting orders |
| Latency | `latency.h` | `latency.cpp` | Preallocated per-stage sample buffers, nearest-rank percentiles, CSV |
| CLI | `cli.h` | – | Option parsing helpers |
| Programs | – | `main.cpp`, `exchange_main.cpp` | `mini_oms` and `exchange` entry points |
| Analysis | – | `tools/analyze.py` | Recomputes benchmarks from raw bars + fills, cross-checks the C++ run, charts, `results/analysis.md` |
| Data fetch | – | `tools/fetch_data.py` | yfinance 1-minute bars → `data/*.csv` |
| Baseline | – | `tools/run_baseline.sh`, `tools/baseline_summary.py` | Reproducible build/test/benchmark capture (Phase 0) |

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
come from one exchange-wide counter and only increase, so every report is unique and ordered within a session. There
is still **no** session logon, heartbeat, message sequence number, order-status request or resend: those are Phase 3.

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
5. **[3]** `RiskGate::check(intent, m, pos)`.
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
`Pipeline::replace` first runs `RiskGate::check_replace`: new size and notional like a new order, and the position
limit on the increase only.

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
              ├─ FeedHandler, RiskGate, OMS     (by value)
              └─ Execution { OMS&, OrderGateway& }   declared last: refers to members above
exchange
 ├─ MdPublisher ── owns Line{UdpSocket}, mt19937_64
 └─ OrderServer ── owns listener TcpSocket, vector<unique_ptr<Session{TcpSocket, StreamDecoder, ExchangeSim | book SessionId}>>,
                   unique_ptr<MatchingEngine> (book mode)
MatchingEngine ── owns arena buffer -> monotonic_buffer_resource -> unsynchronized_pool_resource (declared in that order),
                  OrderBook (maps on the pool), pmr client-id index, per-session outboxes
```

All sockets are RAII, move-only (closed in the destructor). `Pipeline` is non-copyable because `Execution` holds
references into it. Nothing is shared between threads (§7).

## 7. Threading and I/O

- **Both processes are single-threaded.** No locks, atomics or queues. Each process runs one event loop
  (`poll` in `mini_oms`, `ppoll` in `exchange`).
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
| results | byte-identical every run and across -O0/-O2/-O3 (verified, `docs/BASELINE.md`) | identical to file mode at 500 ticks/s; differ at high rates |
| shared book | same: engine state depends only on the call sequence; first mover per tick from a hash of seq | order *arrival* at the exchange depends on timing, so who trades first can differ |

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
- `std::optional<OrderIntent>` is returned by value, and no `std::string` is built per tick.

Allocations that remain, all off the measured steady state:

- `FeedArbiter::pending_` is a `std::map`, so each held packet allocates a node. This only happens after a gap.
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
programs, 17 test executables and `bench_book` link it. Default build type is `RelWithDebInfo` (`-O2 -g -DNDEBUG`). Warnings:
`-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion` (not `-Werror`). There are no
sanitizer, coverage, LTO or `-march` options. Benchmarks: the `--latency` runs (`tools/run_baseline.sh`) and
`bench_book` (order book micro-benchmarks, Phase 1).

## 12. Tests (ctest, no framework: `tests/check.h`)

| test | covers |
|---|---|
| `csv_loader` | exact price parsing, malformed rows, monotonic timestamps, `bars_to_ticks` |
| `feed_handler` | normalisation, gaps (incl. first tick mid-stream), stale/duplicate, bad prices |
| `risk` | each limit, worst-case position with open orders, sell side, kill switch latch |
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
