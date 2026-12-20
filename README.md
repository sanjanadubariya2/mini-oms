# mini_oms

A small end-to-end trading stack in C++17. A simulated exchange replays a week of real NSE
1-minute data for RELIANCE over UDP. A trading process decodes the feed, runs TWAP and VWAP
execution algorithms, checks every order against pre-trade risk limits, sends orders over TCP and
tracks them in an order management system (OMS). A Python script then measures execution cost
against the market and checks the C++ numbers independently.

```
+------------- exchange process: ./build/exchange -------------------------+
|  CSV replay -> UDP publisher              TCP order server -> matching   |
|                                           one shared limit order book    |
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

## Results at a glance

Every day the stack buys 5,000 shares between 09:30 and 15:00 with each algorithm (7 trading days, 2026-12-10 to 12-18):

- **858 child orders, all filled, with no rejects and no order-state errors**, against a shared limit
  order book with synthetic depth (1,030 trades: some children fill across two price levels).
  `tools/analyze.py` recomputes every benchmark and average fill price from the raw data and matches
  the C++ numbers to the paisa.
- **Cost vs market VWAP:** TWAP −3.2 bps (sd 2.0), VWAP −2.9 bps (sd 4.2) on the 6 days both ran.
  The difference (+0.35 bps, t = 0.22) is far too small to detect in 6 days. With thinner synthetic depth
  the cost rises by up to 0.7 bps (`results/analysis.md`).
- **VWAP followed the market's volume curve less closely than TWAP** (6.8 vs 5.0 percentage points).
  Between 09:30 and 15:00, RELIANCE volume is close to flat apart from one-off spikes, and a 5-day
  average volume profile copies those spikes into the following days. See [Post-trade analysis](#post-trade-analysis).
- **Latency:** tick-to-trade is **~150 ns** p50 / **~270 ns** p99 in one process with the original fill
  model, and ~690 ns p50 with the order book (which rebuilds its synthetic depth on every tick). With two
  processes over UDP and TCP it is **~32 µs**, most of it in the kernel's TCP send. The trading loop makes
  **zero heap allocations** once warmed up and pre-faults its buffers; tests check both.
- **Order book:** add 40 ns, cancel ~100 ns, market-order match ~116 ns per operation (`bench_book`, Release).

## Quick start (WSL / Linux)

```bash
cmake -S . -B build && cmake --build build -j
ctest --test-dir build --output-on-failure       # 29 test suites, no framework

./build/mini_oms                    # TWAP and VWAP, in one process
python tools/analyze.py             # costs, charts -> results/analysis.md, results/plots/
```

More runs:

```bash
./build/mini_oms --algo vwap --side sell --qty 2000 --start 10:00 --end 14:00 --slice-min 15
./build/mini_oms --algo periodic    # the Phase 2 placeholder strategy (regression check)
./build/mini_oms --latency          # adds the latency table and results/latency.csv
./build/mini_oms --fill-model touch # the original unlimited-liquidity model (regression mode)
./build/mini_oms --depth-min 20 --depth-bps 0   # thinner synthetic depth: partial fills
./build/bench_book                  # order book micro-benchmarks
./build/mini_oms --help
```

### Two processes: UDP market data + TCP orders (two terminals)

```bash
# terminal 1: the trading side listens for market data first
./build/mini_oms --feed udp --port-b 30002 --latency

# terminal 2: the exchange replays the CSV on lines A and B (5% loss on each)
# and accepts orders on TCP :31001
./build/exchange --port-b 30002 --drop-a 0.05 --drop-b 0.05 --rate 500
```

At `--rate 500` (2 ms per tick) with no packet loss, the two-process run gives almost the same results
as the single-process run: a handful of orders (1–58 of 858 in the Phase 0 baseline) still fill on a
later tick, which moves average prices by up to 10 paise. At higher rates far more orders do (see [Order entry](#order-entry-tcp)).

Recovery and fault options (upgrade Phase 3, see [Recovery](#recovery-upgrade-phase-3)):

```bash
# trading side: ask the exchange's TCP recovery service for ticks lost on both lines, journal every order event
./build/mini_oms --feed udp --port-b 30002 --recovery-port 31002 --journal ~/oms_journal
# exchange: 5% loss per line, and cut every order connection at ticks 400, 1200 and 2000 (of the whole replay)
./build/exchange --port-b 30002 --drop-a 0.05 --drop-b 0.05 --rate 500 --drop-orders-at 400,1200,2000
# rebuild an OMS from a journal file and check its invariants
./build/mini_oms --replay-journal ~/oms_journal/20261210_twap.journal
```

Multicast instead of unicast UDP: `--mcast-a 239.1.1.1 --mcast-b 239.1.1.2` on both programs. Keep the journal on a
Linux filesystem (`~`), not `/mnt/c`: there a plain write costs ~0.5 ms instead of ~1 µs.

Outputs go to `results/`:
- `algo_days.csv`: one row per algo per day.
- `fills_twap.csv` and `fills_vwap.csv`: every child fill.
- `latency.csv`: written with `--latency`.
- `analysis.md` and `plots/`: written by `tools/analyze.py`.

### Get data (Windows or WSL)

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt   # WSL: .venv/bin/python
.venv/Scripts/python tools/fetch_data.py --symbol RELIANCE.NS
```

Yahoo keeps 1-minute bars for only about 7 days, so fetched CSVs are committed to `data/`.

## Pipeline

| Box | File | Job |
|-----|------|-----|
| Exchange | `matching_engine.h`, `order_book.h`, `order_server.h` | One shared price-time priority limit order book (market/limit, DAY/IOC/FOK, partial fills, cancels) with synthetic depth; `exchange_sim.h` keeps the original fill-at-touch model as `--fill-model touch`. Runs in-process or behind TCP |
| 1 Feed Handler | `feed_handler.h` | Detects sequence gaps, drops stale or bad ticks, keeps `MarketState` |
| 2 Strategy | `strategy.h` | Market state + position → `OrderIntent` |
| 3 Pre-trade Risk | `risk.h` | Child / notional / parent / long / short / gross / live-order / rate limits, price collar, stale data, persistent kill switch; reserves before sending (see [Pre-trade risk](#pre-trade-risk-upgrade-phase-4)) |
| 4 Execution | `execution.h` | Registers the order with the OMS, sends it through an `OrderGateway` |
| 5 OMS | `oms.h` | Order state machine, position, average price, realized/unrealized P&L, fill log |

All messages between boxes are defined in `types.h`. `pipeline.h` connects the five boxes.
Prices are integer paise (`int64`) everywhere. The CSV is parsed without going through `double`, so
`1412.30` is exactly 141230 and no rounding error can creep into position or P&L.

## Execution algorithms

A parent order ("buy 5000 between 09:30 and 15:00") is cut into time buckets,
and each bucket gets a share proportional to its weight:

- **TWAP**: every bucket weighs the same.
- **VWAP**: a bucket weighs what the market traded in it over the previous days (`--lookback`, default 5).
  The first day in the file has no history, so VWAP skips it.

`ScheduleStrategy` keeps up with the cumulative target: on each tick it sends a market order for
`target - (filled + open)`, capped at `--max-child`. Rejected shares are retried on the next tick.
Open orders count as done, so it can never buy more than the parent quantity. As a second
guard, risk registers the parent order and refuses any child that would take filled + working past it, and
limits the worst-case long and short position to the parent size.

Each day runs on a fresh pipeline and is judged against that day's window:
- **vs VWAP**: average fill price against the market's volume-weighted price in the window.
- **vs arrival**: against the mid price when the window opened (implementation shortfall).
  This mostly measures how far the market moved during the day, not how well the order was executed.

Costs are in basis points; positive means worse (paid more on a buy, received less on a sell).

### More algorithms (upgrade Phase 7): POV, iceberg, passive

```bash
./build/mini_oms --algo pov --pov-rate-bps 5 --urgency high       # 0.05% of the volume; finish by 15:00
./build/mini_oms --algo iceberg --display 200 --urgency medium     # 200 shares visible at a time, at the bid
./build/mini_oms --algo passive --passive-fill through             # rest at the bid; cross only when behind
./build/mini_oms --algo all --bar-stamp close --passive-fill through   # all five in one run (shared book)
bash tools/phase7_compare.sh && python tools/phase7_summary.py     # each algo alone, plus variants
```

- **POV** trades a share of the market's volume: target = external volume × r / (1 − r), where r is our share of
  *all* volume, ours included. It only counts volume already printed in the window, never more than the parent,
  and `--tape-includes-own 1` takes our own fills off the tape so they can't raise our own target. Urgency decides
  the deadline: low keeps the rate and may end unfilled; medium raises it to `--pov-max-rate-bps` for the last
  30 minutes; high also draws a straight line to the full parent.
- **Iceberg** shows `--display` shares at a time. It sends the next slice only when the current one is used up (a
  partial fill keeps its place), pegged one tick behind / at / across the touch by urgency, within `--limit`.
  It can be amended (smaller, new limit) or cancelled. This is **broker-side** replenishment: every slice is a new
  order with a new id, a fresh risk check and a round trip. A native exchange iceberg (NSE disclosed quantity)
  refreshes inside the exchange under one order id; this simulator's exchange has none.
- **Passive** follows a TWAP schedule mostly with resting limit orders: one child at a time, sized to the next
  schedule step, re-priced when the touch moves away, and a market order only when it is behind by more than a
  tolerance (10 / 5 / 2% of the parent by urgency). At medium and high urgency it takes whatever is left in the
  final 30 minutes.
- **VWAP profile:** `--profile sum|median|capped`, `--lookback 0` (all earlier days), `--blend-pct N` (mix in TWAP).

Two options decide how honest the simulation is. Both default to the earlier behaviour, so earlier results stay
byte-identical:
- `--bar-stamp close` stamps each 1-minute bar when it *ends*, which is when its close and volume are known. The
  CSV's opening time labels every decision a minute early.
- `--passive-fill through` lets a resting order fill only when the market trades *through* its price. A touch
  never fills: the real queue ahead of it, which we can't see, is assumed to take that liquidity.

Each algo run alone, 6 days, buy 5,000 shares 09:30–15:00, `--bar-stamp close --passive-fill through`, medium
urgency (`results/phase7/summary.md`, recomputed independently from the fills):

| | TWAP | VWAP | POV 0.05% | iceberg 200 | passive |
|---|---:|---:|---:|---:|---:|
| completion | 100% | 100% | 93.8% | 61.3% | 100% |
| vs market VWAP, filled shares (bp) | −3.2 | −2.7 | −1.7 | −21.4 | +1.3 |
| shortfall vs arrival, unfilled charged (bp) | −26.1 | −25.6 | −26.0 | −22.7 | −21.7 |
| orders / fills per day | 66 / 66 | 66 / 70 | 310 / 310 | 16 / 19 | 60 / 63 |
| filled by resting orders | 0% | 0% | 0% | 100% | 92% |
| gap from the market's volume curve (pp) | 5.1 | 7.4 | 9.5 | 24.1 | 5.4 |

What the table shows:
- **Resting orders suffer adverse selection.** Passive fills 92% of its quantity with resting orders and still costs
  more than TWAP: under the through rule a resting buy fills only when the price falls through it, so it pays its
  own price just as the market goes lower.
- **Iceberg looks cheap because it is incomplete.** The −21 bp is on the 61% it bought (only on down-moves); with the
  unfilled part charged, it is no better than the others.
- **VWAP's profile tracks the real volume curve worse than a flat schedule** with this little history (5-minute
  buckets, at most 5 earlier days). Median, capped and blended profiles move it by at most 1.4 pp; 6 days cannot
  tell them apart.
- **POV follows the shape of the volume curve but not its scale.** Its tracking gap is large because 0.05% of
  this week's volume is not exactly 5,000 shares a day.


## Market data feed (UDP, A/B lines)

```
exchange ──UDP line A──┐
         ──UDP line B──┴─> MdReceiver ─> FeedArbiter ─> FeedHandler ─> pipelines
```

- **Wire format** (`md_protocol.h`): one fixed 48-byte packet per datagram: a 4-byte header
  (magic, version, type) plus the packed `Tick`. Packets of the wrong size, magic or version are counted as bad and dropped.
- **A/B arbitration** (`feed_arbiter.h`): the exchange sends every tick on both lines.
  The arbiter delivers each sequence number once, in order. If a packet arrives with a gap before it,
  it is held for up to 10 ms in case the missing packet arrives on the other line. After that the
  missing packet is counted as lost. Copies of packets already delivered are counted as duplicates.
- **End of session**: the exchange sends an `EndOfSession` message carrying the last sequence
  number, three times in case one copy is lost, so losses at the very end are counted too. If every
  copy is lost, the receiver stops after 2 s of silence.

Measured on this data with 5% random loss per line, one line alone loses about 140 of 2,625 ticks.
With A/B lines together 3–8 are lost (seeds 1–3): the ticks dropped on *both* lines, expected 2,625 × 0.05² ≈ 6.6.
With `--recovery-port` those are fetched again over TCP and **0** are lost (next section).

## Order entry (TCP)

```
mini_oms pipeline ──NEW / CANCEL / REPLACE──> OrderServer ─> MatchingEngine (one book, all sessions) ─┐
     OMS <──── ACK / FILL / CANCELLED / REPLACED / REJECT / CANCEL_REJECT ─────────────────────────────┘
```

- **Wire format** (`order_protocol.h`): binary, a fixed size per message type, each message starting with a
  4-byte header whose `length` covers the whole message. Version 4 (upgrade Phase 3) adds `Logon`, `LogonAck`,
  `Heartbeat` and `StatusRequest` to version 3 (upgrade Phase 2): `NewOrder` 31 bytes,
  `CancelRequest` 12, `ReplaceRequest` 28, `ExecReport` 86 (exchange order id, exec id, cum / leaves / order
  quantity, current limit), `CancelReject` 38. Any other version is refused (both ends are built together).
- **Order lifecycle** (`oms.h`, [architecture §5](docs/architecture.md)): PENDING_NEW, WORKING, PARTIALLY_FILLED,
  FILLED, PENDING_CANCEL, CANCELLED, PENDING_REPLACE, REJECTED, UNCERTAIN. A pending cancel keeps its risk
  reservation until the exchange confirms it; duplicate reports are dropped by exec id; a lost connection makes
  live orders UNCERTAIN. The ideas follow FIX (ClOrdID, ExecID, CumQty, LeavesQty); it is **not** a FIX
  implementation.
- **Rebuilding messages from the stream**: TCP delivers bytes, not messages, so one read can hold half a
  message or several. `StreamDecoder` buffers bytes and hands out only whole messages. An impossible
  length or unknown version closes the connection, since the rest of the stream can't be trusted.
- **TCP_NODELAY** on both ends: without it, Nagle's algorithm can hold back a 30-byte order
  while it waits to batch it with more data.
- **One session per pipeline** (per algo per day): order ids are numbered per session, as on a real
  exchange, so TWAP and VWAP can both start at 1. All sessions trade against **one shared book**
  (they can trade with each other), and a session's resting orders are cancelled when it disconnects.
  With `--fill-model touch` each session instead has its own fill-at-touch engine, as before Phase 1.
- **Asynchronous reports**: an order's ACK and FILL arrive later and are picked up as soon as the socket is readable
  (the order sockets share the market-data `poll()`). Open orders count toward the strategy's
  progress and the risk limits, so nothing is sent twice. At the end of each day `Pipeline::settle()`
  waits for replies still on their way.
- **The exchange is one single-threaded loop**: it serves order sessions between ticks
  (`ppoll` with sub-millisecond timeouts) and publishes each tick at its scheduled time.

The exchange fills an order at the price *when the order arrives*. If the exchange has
published another tick in the meantime, the order fills on that later tick: a **late fill**, the cost
of latency. Share of orders filled late, measured on this machine (WSL2, loopback):

| replay rate | time per tick | late fills |
|------------:|--------------:|-----------:|
| full speed  | ~0            | 100% (B6 abort fixed in upgrade Phase 3: 10/10 runs ok) |
| 20,000/s    | 50 µs         | 61–68%     |
| 10,000/s    | 100 µs        | 20–46% over 15 runs |
| 2,000/s     | 500 µs        | 0–2%       |
| 500/s       | 2 ms          | 0–58 orders of 858 (0–7%) |

(Phase 0 and Phase 1 runs, both fill models. Late fills vary a lot from run to run on this VM.)

## Recovery (upgrade Phase 3)

Simulated recovery mechanisms modelled on the ideas real venues use; not FIX, not an exchange's actual protocol.
Design and state machines: [architecture §14](docs/architecture.md).

- **TCP is reliable per connection, not per order.** When a connection breaks, an order in flight may or may not
  have reached the exchange, and fill reports in flight are lost. So the order protocol has a session layer:
  - `Logon {session_key, last_exec_id}`: the exchange keeps the session across connections and replays every
    report after `last_exec_id`;
  - heartbeats (default 500 ms) detect a dead peer; the client reconnects with bounded exponential backoff;
  - orders still in doubt are asked about with `StatusRequest`; the exchange answers from its engine, or
    `NOT_RECEIVED`. Orders are **never resent automatically**, and the exchange rejects a repeated client order id;
  - trading resumes only when no order is UNCERTAIN. If the exchange restarted (its session is unknown) or an
    answer contradicts the OMS, the pipeline halts instead of guessing.
  - `--order-session anonymous` keeps the old behaviour (a lost connection ends that day's trading).
- **Journal** (`--journal DIR`): every order, cancel, replace, report and outage is written to an append-only file
  *before* it is acted on, each record with a CRC. `--replay-journal FILE` rebuilds the OMS from it. Durability:
  `write()` without `fsync` (survives a process crash, not a power cut; fsync costs ~2.5 ms per record here).
- **Market data**: when both lines lose a tick, the receiver waits 10 ms for line B, then asks the exchange's
  recovery service (TCP, last 65,536 ticks) to retransmit the range; if it has aged out, it takes a snapshot of the
  current tick; if that fails too, the feed is marked **stale** and the strategies do not trade on it.

| measured (two processes, details in `results/analysis.md`) | result |
|---|---|
| A+B 5% loss each, seeds 1–3: ticks lost without / with recovery | 3–8 / 0 |
| time to recover a hole (mostly the wait for line B) | 11–16 ms |
| order connections cut 3 times (2 sessions each): outages / reconciled / halted | 6 / 6 / 0, every day fully filled |
| one cut with the old anonymous protocol | that day stops: 151 and 164 of 5,000 filled |
| exchange orders = OMS orders; duplicate order ids at the exchange | all 18 runs / 0 |
| tick-to-trade change on the normal path (paired) | none measurable |

Recovery makes the data complete, not on time: an order based on a recovered tick reaches the exchange after
the market has moved. At 500 ticks/s recovery had as many or more late fills than skipping the lost ticks; at
50 ticks/s, where the 10 ms wait fits inside one tick, it had far fewer (2 vs 25).

## Pre-trade risk (upgrade Phase 4)

Simulated broker-style controls; not an exchange's or regulator's rule set. Design, check order and the
reservation table: [architecture §15](docs/architecture.md).

- **Limits** (first failure is the reason code): kill switch; invalid order; no / crossed / stale market data;
  child quantity; price collar against the last trade (`--collar-bps`, default 500); child notional; parent order
  (filled + working + this child ≤ parent); worst-case long and short (every working order assumed filled); gross
  notional; live orders (`--max-open-orders`); approvals per second of *market* time (`--max-orders-per-sec`, so
  replay stays deterministic). Every product and sum is overflow-checked.
- **Check and reserve are one call.** The reservation exists before the order is sent, so two orders one after the
  other always see each other. It shrinks with each fill and is released only on a confirmed CANCELLED, REJECTED or
  FILLED; it stays through a pending cancel and while an order is UNCERTAIN. Risk follows the OMS's view of each
  order by differences, so a duplicate report changes nothing.
- **Kill switch** on total loss (`--max-loss`, rupees) or drawdown; it stays on until an operator resets it with a
  reason. With `--risk-state FILE` it survives restarts (written atomically; an unreadable file counts as tripped).
  `--trip-kill-switch WHY` and `--reset-kill-switch WHY` are the operator commands.
- **Decision log** (`--risk-log FILE`): one CSV row per decision with the measured value and the limit.
- **Threads:** the programs are single-threaded; `ConcurrentRiskEngine` puts one mutex around the engine for
  multi-threaded callers. Atomics alone cannot do it: one decision reads and writes several values together.

| measured (details in `results/analysis.md`) | result |
|---|---|
| risk stage p50, Phase 3 → Phase 4 (paired, in-process, touch / book) | 40 → 111 / 40 → 120 ns |
| tick-to-trade p50 change (paired) | +75 / +81 ns |
| atomic check-then-act, 4 threads, limit 1,000: approvals over the limit | 9,967 / 1,225 / 0 in 3 runs |
| same with the mutex (`test_risk`) | never |
| fault runs (3 cuts, two processes): risk refusals / days fully filled | 0 / 13 of 13 |
| outputs with default limits | identical to Phase 3 (checksums) |

## Latency (`--latency`)

Each step is timed with `steady_clock` (`CLOCK_MONOTONIC`, about 20–30 ns per read on this
machine) into a `LatencyRecorder` that allocates all its storage up front, so recording
never allocates memory or prints in the hot path. Percentiles are computed once at the end
and written to `results/latency.csv`.

| stage | from → to |
|---|---|
| md receive → pipeline | UDP packet woke the receiver → pipeline starts (decoding, A/B arbitration, holding packets behind a gap) |
| feed handler | tick in → market state updated |
| strategy | position view from the OMS + market state → order intent (or nothing) |
| risk check | intent → pass / reject |
| order send | risk passed → order handed to the gateway (TCP `send`) |
| tick-to-trade | packet received (or tick entry, in-process) → order sent |
| order round trip | risk passed (so it includes the send) → first ACK/REJECT read back |

Measured on this machine (WSL2, RelWithDebInfo = `-O2 -g`), in nanoseconds, median of 5 runs
(Phase 0 baseline; method, environment and Release/Debug numbers in [docs/BASELINE.md](docs/BASELINE.md)):

| stage | in-process p50 | p99 | UDP+TCP 10k/s p50 | p99 |
|---|---:|---:|---:|---:|
| md receive → pipeline | – | – | 4,200 | 88,000 |
| feed handler | 30 | 31 | 30 | 130 |
| strategy | 30 | 60 | 80 | 370 |
| risk check | 30 | 31 | 80 | 240 |
| order send | 60 | 610 | 22,700 | 60,000 |
| tick-to-trade | 180 | 920 | 40,600 | 108,000 |
| order round trip | 90 | 1,130 | 69,600 | 183,000 |

**Upgrade Phase 1 update** (same machine, `results/analysis.md`):
- With pre-faulted buffers, in-process tick-to-trade with `--fill-model touch` is p50 151 / p99 271 ns (was 921).
  The old p99 was set by a handful of page faults: 8 deterministic ~2 µs faults per replay.
- With the order book (default), it is p50 691 / p99 1,113 ns. The difference is the per-tick rebuild of the
  synthetic depth, which in-process runs on the same path. Order send itself is p50 100 ns.
- Two processes at 10k/s: tick-to-trade p50 ~32 µs, TCP send ~13–16 µs in both models.

**Upgrade Phase 9 update** (profiling and optimization, [docs/PERFORMANCE.md](docs/PERFORMANCE.md)):
- Profiled with perf (hardware counters), strace and `time`. The code stages are tens of nanoseconds. The
  microseconds are system calls (journal `write()`, loopback TCP `send()`) and waking up from sleep.
- The order journal now copies each record into a shared file mapping, with the same crash guarantee: about
  1.0 → 0.2 µs per record, and with `--journal` book tick-to-trade p50 goes from 2.3 to 1.0 µs.
- New options `--pace-wait spin` and `--rx-wait spin` spin instead of sleeping between ticks: tick-to-trade p50
  halves (paced 11.1 → 5.9 µs; UDP+TCP 52 → 26 µs), at the cost of a core.
- Three ideas made no end-to-end difference, or made it worse, so they were reverted: reusing book levels,
  `recvmmsg`, and a `match` overload.
- Also covered: seven compiler settings, CPU affinity, Nagle, poll vs epoll, and new ASan+UBSan builds. The
  sanitizers found and fixed two misaligned references to packed fields.

What the numbers say:

- **The trading logic is not the bottleneck.** Feed handler, strategy and risk together
  take about 100–150 ns. About 30 ns of each figure is the clock read itself, so feed handler and risk
  are at the smallest time this method can measure.
- **The kernel is.** One TCP `send` costs about 23 µs, and from risk check to reading the ACK takes about 70 µs:
  system calls and loopback networking inside a WSL2 VM, on 4 vCPUs shared by both processes. That's why
  orders fill late at 10,000 ticks/s (100 µs per tick): order plus reply take most of a tick, more at p99.
- **The slow cases are far slower than the median.** p99 is 3–10× p50, and the maximum is often
  milliseconds, caused by thread scheduling, interrupts and the VM. Real systems pin threads to
  dedicated cores, busy-poll instead of sleeping in `poll`, and bypass the kernel's network stack
  (e.g. Solarflare/Onload, DPDK).
- **md receive → pipeline** includes the A/B arbiter holding ticks behind a gap (up to 10 ms),
  so its p99 is time spent waiting, not CPU time.
- **Compiler optimisation**: a Debug (`-O0`) build has a tick-to-trade p50 of about 530 ns, against about 180 ns
  at `-O2` and 170 ns at `-O3` (strategy 150 ns → 30 ns). Try it: `cmake -S . -B build-debug -DCMAKE_BUILD_TYPE=Debug`.

Keeping the hot path fast, checked by tests:

- `test_hot_path` replaces the global `operator new` with a counter and runs 6,000 ticks and 4,000+
  TWAP orders after a warm-up: **zero heap allocations** once running.
- To get there, the OMS stores orders in a `std::vector` indexed by order id (no hash map
  nodes), containers are `reserve()`d at the start of each day, and nothing builds a
  `std::string` per tick.

## Threads (upgrade Phase 5, `--threads mt`)

The default is one thread. `--threads mt` runs the trading side on five threads, each the only owner of its state,
joined by bounded wait-free single-producer single-consumer rings:

```
md receive → feed (A/B, recovery, feed handler) → strategy → risk + OMS ⇄ gateway (simulator / book / TCP)
                                                     ▲ seqlock: OMS's latest position view (never blocks)
```

```bash
./build/mini_oms --threads mt                              # yield between polls (default policy)
./build/mini_oms --threads mt --wait block --latency       # sleep on eventfd doorbells; per-stage queue waits
./build/mini_oms --threads mt --lockstep                   # exact single-threaded results, slow
./build/mini_oms --threads mt --pace-tps 5000 --repeat 4 --perf   # replay at a fixed rate, ticks/s and cores
./build/mini_oms --threads mt --cpus 0,1,2,3,3 --queue-cap 64     # pin md,feed,strategy,oms,gateway; small rings
```

After the run it prints each thread's CPU and busy %, and each ring's messages, full events (backpressure: producers
wait, nothing is dropped), high-water mark and sleeps / wake-ups. Measured on this 4-vCPU laptop VM
(`results/analysis.md`, `results/phase5/`): **one thread has the lower latency at every rate tested** (paced replay
p50 2–17 µs vs 136–240 µs with `--wait block`; over UDP + TCP 52 vs 159 µs), while unpaced throughput can double with
`--wait yield` (~400k vs ~195k ticks/s, at 4.3 cores instead of 0.9). `--lockstep` reproduces the single-threaded
output files exactly; free-running results can differ under load (orders in flight hit the open-order limit).
`tools/tsan_tests.sh` runs the threaded tests and pipeline under ThreadSanitizer; `bench_spsc` measures the ring.

## Desk: many instruments, many clients (upgrade Phase 6, `./build/desk`)

`desk` is a separate program: an instrument master, a per-instrument feed with its own sequence numbers and
recovery, one order book per instrument, and many parent orders (each its own TWAP, OMS and exchange session) from
several client accounts, with risk checked per (client, instrument) **and** per account across all instruments.
Everything runs in one process (in-process exchange, publisher and snapshot service).

**Data.** Instrument 1 is one real RELIANCE day from `data/` (unless `--no-historical`); every other instrument is
**synthetic** (seeded random walk, `SYN0001`…, update rates ∝ 1/k with `--skew 1`). The output always says how many
of each, and the synthetic ones say nothing about real markets.

```bash
./build/desk --symbols 50 --messages 200000                       # RELIANCE + 50 synthetic, single thread
./build/desk --symbols 50 --messages 200000 --threads mt --shards 3   # instruments split over 3 shard threads
./build/desk --symbols 100 --loss-ppm 2000                         # drop 0.2% of packets: per-instrument recovery
./build/desk --symbols 100 --account-gross-cr 2 --account-open 8   # account limits that bind across instruments
./build/desk --symbols 500 --no-historical --rate 20000 --threads mt --shards 2   # paced, latency per stage
```

After a run it prints throughput, tick-to-send percentiles, risk queue and ring statistics, memory, fairness
between instruments, parent completion, risk refusals by reason, feed recovery counts, and an invariant check
(the fill ledger == every parent's OMS == the risk engines, for every client and instrument; account limits held at
every approval). It exits 1 if that check fails.

Measured on this 4-vCPU laptop VM (`results/analysis.md`, `results/phase6/`; 90 runs, all synthetic instruments):

| instruments | single thread | 3 shards + risk thread | tick-to-send p50 / p99 at 20k pkt/s, single / 2 shards |
|---:|---:|---:|---:|
| 1 | 868k pkt/s | 752k | 10.3 / 74 µs · 15.0 / 392 µs |
| 100 | 771k | 1.28M | 6.5 / 351 µs · 9.7 / 6,223 µs |
| 500 | 548k | 1.19M | 7.6 / 410 µs · 10.6 / 9,504 µs |

Sharding buys throughput once there is more than one instrument to split (1.6–2.2×), and costs tail latency
(milliseconds, from threads being descheduled on 4 shared vCPUs). Memory is about 155 KB per extra instrument with
two parents. With 2,000 ppm loss every lost packet is noticed on its own instrument and recovered by snapshot
while the others keep trading.

## Post-trade analysis

`tools/analyze.py` reads `results/` and the raw bars and writes [results/analysis.md](results/analysis.md)
(full per-day tables) and three charts. It recomputes market VWAP, arrival price, average fill
price, quantities and order counts from scratch, and exits with code 1 if any differ from the C++ run.

| algo | days | vs VWAP (bps) | sd | vs arrival (bps) | of which spread | tracking gap (pp) |
|---|---:|---:|---:|---:|---:|---:|
| TWAP | 6 | −3.3 | 2.0 | −26.6 | +0.4 | 5.0 |
| VWAP | 6 | −2.9 | 4.2 | −26.3 | +0.4 | 6.8 |

![cost vs market VWAP per day](results/plots/cost_vs_vwap.png)

- **Both algos "beat" VWAP by about 3 bps, and that's luck, not skill.** It only means the market happened to
  trade more of its volume at moments when the price was above the day's time-average. On 12-10 heavy
  volume came at the lows instead (14:00), and TWAP paid +30 bps. With 6 days and a standard deviation
  of 2–4 bps, the +0.3 bps difference between the algos is noise.
- **Spread cost**: each buy fills at the ask, 5 paise above the price the market VWAP is built
  from, so every order starts 0.4 bps behind. The rest of the cost is timing.
- **vs arrival (−26 bps)** mostly reflects RELIANCE falling about 5% over the week: buying across the day
  beat buying everything at 09:30. Over a week that rose, the same schedule would show a large positive cost.

![share of the order done vs share of the day's volume](results/plots/volume_tracking.png)

**The tracking gap** is the average distance between the share of the order done and the share of the
day's volume already traded: what a VWAP algorithm tries to keep at zero. VWAP was closer on only
2 of 6 days. The volume data shows why:

- Between 09:30 and 15:00, each 15-minute bucket should hold about 4.5% of the volume if trading were flat.
  On 12-10 the 14:00 bucket held **12.9%**, and VWAP on 12-11, whose only history was 12-10, bought heavily at 14:00 on a day when nothing happened then.
- On 12-16 a block trade put **16.9%** of the day's volume into 11:30. That spike then sat in the
  profile for the following days.

A 1–5 day **average** is a noisy forecast of a profile that is nearly flat in this window. The
U-shape that makes VWAP worth using lies outside the window: per minute, this data trades 1.8× the
window's average volume in 09:15–09:30 and 2.9× in 15:00–15:30. Improvements to try: 20+ days of history, a **median** or capped profile instead of a mean,
blending the forecast with a flat profile, or adjusting the schedule during the day to the
volume actually traded.

![child fills over the price](results/plots/fills_by_day.png)

## Transaction cost analysis (upgrade Phase 8)

```bash
python tools/tca.py all        # scenarios -> 90 simulator runs (WSL on Windows) -> reconcile -> stats -> charts
python -m unittest discover -s tests/python
```

`tools/tca.py` evaluates TWAP, VWAP, POV, iceberg and passive on the observed bars, on 7 synthetic market
scenarios (rising, falling, sideways, high volatility, low liquidity, volume spikes, a 30-day bootstrap) and on
6 one-model-at-a-time sensitivity runs. All settings are in `tools/tca_config.json`. Only the bars are
observations. Quotes, depth, latency, impact, queue position and fees are **modelled assumptions**, named in
every table. Every metric is recomputed from the raw fills, orders and bars and reconciled against the C++ logs
(141,115 checks, 0 mismatches). VWAP profiles and the POV rate use earlier days only (walk-forward), checked by
recomputation and by a run with the last day removed. Full results:
[results/phase8/tca_summary.md](results/phase8/tca_summary.md).

Observed bars, 6 days, buy 5,000 shares 09:30–15:00 (shortfall vs arrival incl. unfilled shares, + = cost):

| algo | completion | shortfall bp [95% CI] | vs VWAP bp | paired − TWAP bp [95% CI] | p (Holm) |
|---|---:|---:|---:|---:|---:|
| TWAP | 100% | −26.0 [−77, +29] | −3.1 | – | – |
| VWAP | 100% | −25.4 [−79, +29] | −2.5 | +0.6 [−2.3, +3.4] | 1.00 |
| POV | 98.1% | −24.8 [−79, +32] | −1.8 | +1.2 [−3.1, +5.5] | 1.00 |
| iceberg | 61.3% | −22.7 [−63, +25] | −21.4 | +3.3 [−10, +22] | 1.00 |
| passive | 100% | −21.9 [−73, +32] | +1.0 | +4.1 [+3.0, +5.3] | 0.25 |

- **No strategy is better than another on this evidence.** With 6 days the smallest p-value a paired sign-flip
  test can give is 0.031, and nothing survives correction for 8 comparisons.
- **The −26 bp is the market, not the algorithm.** RELIANCE fell during these days. The same schedules cost about
  +50 to +90 bp on the rising synthetic days and saved about 67 to 82 bp on the falling ones. That is why
  execution quality is judged with paired differences and kept apart from trading profitability.
- **Benchmarks can be gamed by not trading.** On rising days iceberg "beat" VWAP by 75 bp on the 27% it filled,
  but had the worst shortfall (+87 bp) once the unfilled shares were charged.
- **Model assumptions move the answers.** Passive's +4 bp vs TWAP comes from the conservative trade-through fill
  rule (adverse selection) and shrinks to +1.6 bp with a one-bar order delay. Impact ×10 costs POV +9.5 bp more
  than TWAP. A ₹26 crore parent under the default risk limits stops at about 39% (gross-exposure rejects, then
  the loss kill switch).

![cumulative target vs execution](results/phase8/plots/cumulative_target_vs_execution.png)
![transaction cost by scenario](results/phase8/plots/transaction_costs.png)

More charts in `results/phase8/plots/`: volume curves, execution prices, paired differences, latency ECDFs.

## Limitations

Data:
- Free 1-minute OHLCV bars, not real quotes. Each bar becomes one tick with `last = close` and a
  synthetic spread of `bid/ask = close ∓ 0.05`.
- About 7 trading days (Yahoo's limit), one symbol. Every statistic above comes from 6–7 days.
- Yahoo reports the first bar of each day (09:15) with volume 0.

Fill model:
- **The order book's depth is synthetic.** Minute bars have no order book, so on every tick the exchange
  posts made-up liquidity around the bid/ask (default 5 levels per side, each `max(100 shares, 1% of the
  bar's volume)`). It is a model, not historical depth, and results under it depend on its parameters
  (see `results/analysis.md`).
- Liquidity taken is back on the next tick: there is no lasting market impact. Resting orders have no
  queue position against the (unknown) real queue and fill only when the price moves through them.
- With the default depth, 5,000 shares a day in children of ~76 shares rarely exhausts the first level,
  so costs are within 0.1 bp of the original fill-at-touch model. Thinner depth or larger orders show the difference.
- The strategies only send market orders. The exchange and OMS support resting limits, IOC, FOK, cancel and replace,
  but no strategy uses them yet (they are exercised by the tests).
- `--fill-model touch` keeps the original model (every order fills in full at the touch) as a regression
  mode; it reproduces the Phase 0 results byte for byte.

Recovery (upgrade Phase 3):
- The exchange keeps its sessions in memory only: if it restarts, clients halt (no failover, no exchange journal).
- A snapshot is the latest top-of-book tick; the volume of skipped ticks is lost.
- The journal does not store the risk state; the kill switch is persisted separately (`--risk-state`, Phase 4). `mini_oms --journal` writes
  journals; restoring a running pipeline from one is exercised only by the tests (`test_journal`).

Risk (upgrade Phase 4):
- Each algo has its own account (limits per algo per day); a shared account is tested but not wired into `mini_oms`.
- The kill switch stops new orders but does not cancel working ones; the state file is read when each pipeline
  starts, so a trip does not stop a pipeline already running.
- Market orders are reserved at the touch; a sweep through the book can fill worse. Gross exposure and drawdown
  are evaluated only when an order is decided.

Threads (upgrade Phase 5):
- Five threads on a four-vCPU VM: the spin and yield policies are oversubscribed, so their numbers measure CPU
  contention, not the design on dedicated cores. No isolated-core or kernel-bypass experiments.
- Free-running multithreaded results depend on scheduling under load; only `--lockstep` is exact.
- The threaded path has no allocation-counting test (the single-threaded one does).

Multiple instruments (upgrade Phase 6, `desk`):
- Every instrument except RELIANCE is **synthetic** (random walks, made-up volumes): the scaling numbers say how the
  code scales, nothing about real markets. Multi-instrument market data, recovery and the exchanges are in-process
  (simulated); the networked programs still serve one instrument.
- Account exposure is valued at each instrument's last risk-event mark; a sparse instrument notices a loss only at
  its next update; every shard reads the whole channel; one risk thread serves every account; one trading day.

Not built:
- Networked multi-instrument market data and order entry. The exchange is one thread; the trading side is one
  thread unless `--threads mt`.
- Latency was measured in a WSL2 VM over loopback. It shows the shape of the costs (code vs kernel),
  not the absolute numbers a production server would achieve.

## Project layout

```
include/, src/   one header + source per box, plus the networking layer
tests/           29 test executables (ctest), including real UDP/TCP over localhost and real threads;
                 tests/python/test_tca.py (unittest, the TCA framework)
bench/           bench_book.cpp (order book), bench_recovery.cpp (arbiter, recovery, journal, reconnect),
                 bench_risk.cpp (risk checks, mutex contention, the atomic race),
                 bench_spsc.cpp (ring throughput, false sharing, hand-off per wait policy, seqlock),
                 bench_hotpath.cpp (book refresh, codecs, feed handler, strategy, OMS; upgrade Phase 9)
tools/           fetch_data.py (yfinance), analyze.py (post-trade analysis), tsan_tests.sh, phase5_summary.py,
                 phase6_regression.sh, phase6_scaling.sh, phase6_summary.py (multi-instrument desk)
                 phase7_compare.sh, phase7_summary.py, phase7_latency.sh (execution algo comparison)
                 tca.py, tca_config.json, phase8_latency.sh (transaction cost analysis, upgrade Phase 8)
                 phase9_profile.sh, phase9_experiments.sh, phase9_verify.sh, asan_tests.sh (performance, Phase 9)
data/            committed 1-minute bars
results/         outputs of the last run, analysis.md, plots/
```

## Status

- [x] Phase 0: project layout, CMake, tests
- [x] Phase 1: core types, CSV loader, data fetch
- [x] Phase 2: all 5 boxes in one process
- [x] Phase 3: TWAP / VWAP
- [x] Phase 4: exchange as separate process, UDP feed with A/B arbitration
- [x] Phase 5: TCP order entry, one session per pipeline
- [x] Phase 6: latency measurement
- [x] Phase 7: post-trade analysis and write-up
- [x] Upgrade Phase 0: audit and verified baseline (`docs/BASELINE.md`)
- [x] Upgrade Phase 1: shared limit order book and matching engine (`IMPLEMENTATION_PROGRESS.md`)
- [x] Upgrade Phase 2: order lifecycle, cancel/replace, protocol v3 (`IMPLEMENTATION_PROGRESS.md`)
- [x] Upgrade Phase 3: session layer v4, reconnect and reconciliation, journal, market-data recovery, multicast
- [x] Upgrade Phase 4: pre-trade risk engine with reservations, limits, decision log, persistent kill switch
- [x] Upgrade Phase 5: optional five-thread pipeline over SPSC rings, wait policies, lockstep, measured trade-offs
- [x] Upgrade Phase 6: multi-instrument, multi-client desk: instrument master, per-instrument recovery, account-level
      risk across instruments, sharding by instrument with central risk, scaling to 500 instruments (`./build/desk`)
- [x] Upgrade Phase 7: POV, broker-side iceberg and passive limit execution; VWAP median / capped / blended
      profiles; conservative passive-fill rule and bar-close timestamps against look-ahead; strategy comparison
- [x] Upgrade Phase 8: transaction cost analysis: spread / latency / impact / queue / fee models, synthetic market
      scenarios, walk-forward calibration, paired statistics, independent reconciliation, charts (`tools/tca.py`)
- [x] Upgrade Phase 9: performance engineering: perf / strace / time profiles, investigations (compiler, inlining,
      affinity, wait policies, Nagle, poll, logging, throughput), mapped journal, spin options, ASan+UBSan build
      (`docs/PERFORMANCE.md`)
