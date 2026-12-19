# mini_oms architecture

As of commit `21df30e` (Phase 0 audit baseline). This is a **local simulator**: it replays
historical 1-minute bars, and the "exchange" is a program in this repository. Nothing here
connects to a real market, and no behaviour below should be read as how NSE/BSE actually work
unless it says so.

## 1. Processes

```
+------------- exchange process: ./build/exchange -------------------------+
|  CSV replay -> UDP publisher              TCP order server -> matching   |
+-------+-------------------------------------------------^----------+-----+
        | UDP, lines A + B                                | NewOrder | ACK / FILL / REJECT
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
| `--feed file` (default) | CSV read in-process | `ExchangeSim` in-process (`--orders sim`) | none |
| `--feed udp` | `MdReceiver` on 1 or 2 UDP ports | `TcpOrderGateway` → `exchange` (`--orders tcp`) | separate process |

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
| Order-entry protocol | `order_protocol.h` | `order_protocol.cpp` | `NewOrderMsg` 30 B, `ExecReportMsg` 37 B, `StreamDecoder` (length-prefixed reassembly) |
| TCP sockets | `tcp.h` | `tcp.cpp` | RAII non-blocking TCP, `TCP_NODELAY`, `MSG_NOSIGNAL` |
| TCP gateway | `tcp_gateway.h` | `tcp_gateway.cpp` | `OrderGateway` over TCP (client side) |
| Exchange matching | `exchange_sim.h` | `exchange_sim.cpp` | `ExchangeSim`: fills at touch, rests non-crossing limits; also an in-process `OrderGateway` |
| Order server | `order_server.h` | `order_server.cpp` | TCP listener, one `Session` (socket + decoder + `ExchangeSim`) per connection, cancel on disconnect |
| Latency | `latency.h` | `latency.cpp` | Preallocated per-stage sample buffers, nearest-rank percentiles, CSV |
| CLI | `cli.h` | – | Option parsing helpers |
| Programs | – | `main.cpp`, `exchange_main.cpp` | `mini_oms` and `exchange` entry points |
| Analysis | – | `tools/analyze.py` | Recomputes benchmarks from raw bars + fills, cross-checks the C++ run, charts, `results/analysis.md` |
| Data fetch | – | `tools/fetch_data.py` | yfinance 1-minute bars → `data/*.csv` |
| Baseline | – | `tools/run_baseline.sh`, `tools/baseline_summary.py` | Reproducible build/test/benchmark capture (Phase 0) |

## 3. Wire formats (simulated, not NSE/BSE formats)

All wire structs are packed with `#pragma pack(push, 1)`, trivially copyable, and sent in **host byte order**
(little-endian on both ends). Real exchange protocols specify byte order explicitly; this one doesn't need to.

| message | size | fields |
|---|---:|---|
| `Tick` | 44 | seq u64, ts_ns i64, bid/ask/last i64 paise, volume u32 |
| MD packet | 48 | header {magic, version, type} + `Tick`, or `EndOfSession{last_seq}` |
| `NewOrderMsg` | 30 | hdr {length u16, type, version}, cl_ord_id u64, side, ord_type, qty i64, limit_px i64 |
| `ExecReportMsg` | 37 | hdr, exec_type, cl_ord_id u64, last_qty i64, last_px i64, ts_ns i64 |

There is **no** cancel, replace, order-status or session-logon message, and `ExecReportMsg` has no
`leaves_qty` / `cum_qty` / exchange order id. The receiver derives remaining quantity from its own `Order`.

## 4. Tick-to-trade flow

### In-process (`--feed file`)

`main` → `AlgoSession::on_tick(t)` → for each algo's `Pipeline::on_tick(t, rx_ns = 0)`:

1. `gateway_->on_market_tick(t)`: `ExchangeSim` updates bid/ask and fills any resting limit that now crosses.
2. `deliver_reports()`: reports so far → `OMS::on_exec_report`.
3. **[1]** `FeedHandler::on_tick`: seq check (stale → drop, gap → count), price check (`bid <= 0 || ask < bid || last <= 0` → drop), update `MarketState`.
4. **[5]→[2]** `OMS::view(last)` builds a `PositionView`; `Strategy::on_market(m, pos)` returns an optional `OrderIntent`.
5. **[3]** `RiskGate::check(intent, m, pos)`.
6. **[4]** `Execution::send`: `OMS::on_new_order` (NEW, id = n+1) then `gateway.send_order(order)`.
   `ExchangeSim` immediately queues ACK + FILL (market orders fill in full at the touch).
7. `deliver_reports()` again: the OMS sees ACK → ACKED, FILL → FILLED within the same tick.

### Two processes (`--feed udp`)

`exchange` loop: `server.poll(until next tick time)` → `publisher.publish(tick)` on A (and B) →
`server.on_tick(tick)` (every session's `ExchangeSim` sees it). After the last tick: `end_session` ×3,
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
| order send | risk passed | `Execution::send` returned | in-process includes `ExchangeSim` matching; TCP includes the `send()` syscall |
| tick-to-trade | `rx_ns` (UDP) or pipeline entry (file) | `Execution::send` returned | in-process also includes step 1–2 (`on_market_tick`, report delivery) |
| order round trip | **risk passed** (before send) | batch of reports polled | first non-FILL report per order (ACK or REJECT); measured before the OMS processes the batch |

Each `mono_ns()` read costs ~20–30 ns on this machine and is inside the measured intervals.

## 5. Order lifecycle

```
OMS:   NEW --ACK--> ACKED --FILL--> PARTIALLY_FILLED --FILL--> FILLED
        |             |                    |
        +--REJECT-----+-------REJECT-------+--> REJECTED
```

- The exchange sends **ACK then FILL** for a marketable order, ACK for a resting limit, and REJECT for invalid
  qty/price or no market yet. Today every fill is a full fill, so the `PARTIALLY_FILLED` path is handled by the
  OMS but never produced by the exchange.
- Reports that break the state machine (unknown id, fill before ACK, overfill, report after a terminal state) are
  counted as **anomalies** and ignored.
- Position: `open_cost_` holds the exact cost of the open shares in paise. Average price is derived for display only.
  Flips from long to short realise P&L on the closing part and open the remainder at the fill price.
- Risk counts open orders (`open_buy_qty` / `open_sell_qty`) in the worst-case position. The strategy counts them as
  done (`target − (filled + open)`), so an order in flight is never re-sent.
- Kill switch: trips when `total_pnl <= −max_loss` at check time and **latches** (only a restart clears it).

## 6. Ownership

```
main
 ├─ LatencyRecorder (stack, optional)  ── raw non-owning pointer ──> Pipeline / AlgoSession
 ├─ MdReceiver ── owns UdpSocket[], FeedArbiter
 └─ AlgoSession
     └─ Run per algo per day
         ├─ unique_ptr<ScheduleStrategy>
         └─ unique_ptr<Pipeline>
              ├─ Strategy&                      (reference into Run)
              ├─ unique_ptr<OrderGateway>       (ExchangeSim | TcpOrderGateway owning TcpSocket + StreamDecoder)
              ├─ FeedHandler, RiskGate, OMS     (by value)
              └─ Execution { OMS&, OrderGateway& }   declared last: refers to members above
exchange
 ├─ MdPublisher ── owns Line{UdpSocket}, mt19937_64
 └─ OrderServer ── owns listener TcpSocket, vector<unique_ptr<Session{TcpSocket, StreamDecoder, ExchangeSim}>>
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

Nothing iterates an unordered container to produce output. `late_fill_orders()` uses an `unordered_set`
but only to count.

## 9. Memory allocation

Hot path (per tick / per order) after warm-up: **no heap allocation**, verified by `tests/test_hot_path.cpp`,
which replaces global `operator new`. This is how:

- `OMS::reserve`, `Pipeline::reserve` (4,096 orders/day), and reused report buffers (`clear()` keeps capacity).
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
- `OrderGateway`: any order transport. `ExchangeSim` and `TcpOrderGateway` exist.
- `GatewayFactory` (in `AlgoSession`): one gateway per pipeline per day.
- `TickCallback` + `PollHook` (in `MdReceiver`): any consumer of arbitrated ticks; extra fds on the same `poll()`.

## 11. Build

CMake ≥ 3.16, C++17 (`CMAKE_CXX_EXTENSIONS OFF`). All sources build into one static library `oms_core`; the two
programs and 15 test executables link it. Default build type is `RelWithDebInfo` (`-O2 -g -DNDEBUG`). Warnings:
`-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion` (not `-Werror`). There are no
sanitizer, coverage, LTO or `-march` options, and no benchmark target. The timed measurements are the `--latency`
runs (`tools/run_baseline.sh`).

## 12. Tests (ctest, no framework: `tests/check.h`)

| test | covers |
|---|---|
| `csv_loader` | exact price parsing, malformed rows, monotonic timestamps, `bars_to_ticks` |
| `feed_handler` | normalisation, gaps (incl. first tick mid-stream), stale/duplicate, bad prices |
| `risk` | each limit, worst-case position with open orders, sell side, kill switch latch |
| `oms` | lifecycle incl. partial fills, reject releases open qty, anomalies, position and P&L |
| `exchange_sim` | rejects (no market, bad order), market at touch, limit rests then fills, round trip through OMS |
| `strategy` | schedule maths, catch-up, no overshoot, child cap, sell side, time helpers |
| `analytics` | day split, bucket volumes, benchmarks, bps |
| `pipeline` | end-to-end TWAP on a synthetic day, risk stopping the algo |
| `session` | per-day runner, VWAP profile weighting |
| `md_feed` | MD wire format, every arbiter case |
| `udp` | real sockets on localhost: A/B recovery, double loss, lost end-of-session, junk, `PollHook` |
| `order_protocol` | encode/decode, byte-at-a-time and coalesced streams, corrupt input |
| `tcp` | market round trip, resting order filled on a later tick, independent sessions, disconnect, garbage, connection refused, pipeline over TCP == in-process |
| `latency` | percentiles, recorder overflow, every stage recorded |
| `hot_path` | zero heap allocations over 6,000 ticks / 4,000+ orders after warm-up |
