# mini_oms

A C++17 trading simulator built end to end: a simulated exchange with a shared limit order book, UDP market data
on redundant A/B lines with TCP gap recovery, five execution algorithms, an atomic check-and-reserve pre-trade risk
engine, a binary TCP order protocol with sessions and replay, an order management system (OMS) with a full order
lifecycle, a write-ahead journal, an optional multithreaded pipeline, a multi-instrument desk, and a Python
transaction cost analysis (TCA).

> **This is a local simulator.** It replays about a week of free historical NSE 1-minute bars for one stock
> (RELIANCE) against an exchange program in this repository, on one machine. The bid/ask spread and the order book
> depth are **modelled**, not historical. It has never connected to a market, it is **not exchange-certified**,
> and it is **not suitable for live financial execution**. The protocols are its own, not NSE's, BSE's or FIX.

## Why this project

It was built to learn, by building and measuring, how an institutional execution stack works: how a tick becomes an
order, what can go wrong between the two, and how each failure is contained. That covers lost packets, dropped
connections, duplicate reports, racing cancels, over-execution and stale data. Every claim below comes from a test
or a recorded measurement in `results/`, and the limits of each are stated.

## Architecture

```
+------------------------------ exchange process: ./build/exchange ------------------------------+
|  CSV replay --+--> UDP publisher: lines A + B (unicast or multicast, seeded loss)                |
|               +--> MdRecoveryServer: last N ticks; retransmit / snapshot over TCP :31002        |
|               +--> MatchingEngine: ONE shared price-time book + synthetic depth (a model)        |
|                    OrderServer TCP :31001: sessions outlive connections, report log for replay,  |
|                    ClOrdID dedup, heartbeats, STATUS, cancel-on-disconnect, fault injection      |
+-------+--------------------------------------------+-----------------^-----------+--------------+
        | UDP A/B                  Retransmit /      | NewOrder/Cancel/ | ACK/FILL/CANCELLED/
        v                          Snapshot (TCP)    | Replace/Status   | REJECT/REPLACED/STATUS
+-------+------------------------- mini_oms process: ./build/mini_oms --+-----------v--------------+
|  [1] Feed: A/B arbiter -> FeedRecovery (retransmit, snapshot, stale) -> FeedHandler (MarketState) |
|  [2] Strategy: TWAP | VWAP | POV | iceberg | passive   ->  OrderIntent (filled + working counted) |
|  [3] Risk: check_and_reserve: 11 limits + reservation in ONE call; kill switch (persistent)       |
|  [4] Execution: OMS assigns the id -> journal -> TcpOrderGateway (logon, heartbeat, reconnect)    |
|  [5] OMS: 9-state lifecycle, exec-id dedup, exact cum notional, position, P&L  <---- reports      |
|      OrderJournal: append-only, CRC-framed, memory-mapped; --replay-journal rebuilds the OMS      |
|      day end: OMS + risk + parent + peak-exposure invariants (exit status 3 if any fails)         |
+--------------------------------------------------------------------------------------------------+
   --threads mt: the same work on 5 threads (md -> feed -> strategy -> risk+OMS <-> gateway), SPSC rings
   ./build/desk: many instruments x many clients, sharded by instrument, one central account-risk thread
   tools/tca.py: scenarios -> simulator runs -> reconciliation against the C++ logs -> statistics -> charts
```

| box | main files | detail |
|---|---|---|
| exchange | `matching_engine.h`, `order_book.h`, `order_server.h`, `exchange_sim.h` (touch regression model) | [architecture §13](docs/architecture.md) |
| market data | `md_protocol.h`, `md_receiver.h`, `feed_arbiter.h`, `md_recovery.h`, `feed_handler.h` | [network_protocol](docs/network_protocol.md) |
| strategies | `strategy.h` (TWAP/VWAP), `exec_algos.h` (POV, iceberg, passive) | [execution_algorithms](docs/execution_algorithms.md) |
| risk | `risk.h`, `account_risk.h` | [risk_management](docs/risk_management.md) |
| orders | `order_protocol.h`, `tcp_gateway.h`, `tcp.h`, `oms.h`, `journal.h` | [order_lifecycle](docs/order_lifecycle.md) |
| threads | `spsc_ring.h`, `seqlock.h`, `threading.h`, `threaded_session.h`, `desk.h` | [concurrency](docs/concurrency.md) |

Integer prices in paise everywhere (`int64`; the CSV is parsed without `double`). Zero heap allocations on the
single-threaded hot path once warm, which a test checks.

## Build and run (WSL / Linux)

Requirements: a C++17 compiler (developed and tested with g++ 15.2 only), CMake ≥ 3.16, Linux (sockets, `poll`, `eventfd`, `mmap`). Python 3 with
`requirements.txt` for the analysis. Developed on Ubuntu under WSL2 with g++ 15.2.

```bash
cmake -S . -B build && cmake --build build -j          # RelWithDebInfo by default
ctest --test-dir build --output-on-failure              # 29 suites, no framework (tests/check.h)
bash tools/demo.sh                                      # build + tests + four demonstrations, ~3 minutes
```

`tools/demo.sh` shows, from one run: all five algorithms in one process with per-stage latency; two processes with
5% loss on each UDP line and order connections cut 3 times; every OMS rebuilt from its journal and reconciled
against the exchange's own counts; and the sharded desk with 101 instruments and shared account limits.

By hand:

```bash
./build/mini_oms                                  # TWAP + VWAP, one process, shared book
./build/mini_oms --algo all --latency             # all five algos, per-stage latency
./build/mini_oms --fill-model touch               # the original fill-at-touch model (regression mode)

# two processes (two terminals): trading side first, then the exchange
./build/mini_oms --feed udp --port-b 30002 --recovery-port 31002 --journal ~/oms_journal
./build/exchange --port-b 30002 --drop-a 0.05 --drop-b 0.05 --rate 2000 --drop-orders-at 400,1200,2000
./build/mini_oms --replay-journal ~/oms_journal/20261210_twap.journal

./build/desk --symbols 100 --threads mt --shards 3 --loss-ppm 2000   # many instruments, many clients
python tools/tca.py all                                              # TCA backtests (Windows or Linux)
bash tools/final_validation.sh                                       # everything below, ~40 minutes
```

Keep journals on a Linux filesystem (`~`), not `/mnt/c`. Correctness builds: `-DOMS_ASAN=ON` (AddressSanitizer +
UBSan, `tools/asan_tests.sh`) and `-DOMS_TSAN=ON` (ThreadSanitizer, `tools/tsan_tests.sh`). Fetch fresh data:
`python tools/fetch_data.py --symbol RELIANCE.NS` (Yahoo keeps 1-minute bars for about 7 days, so the CSV is committed).

## Verified results

From `tools/final_validation.sh` on the final tree (`results/final/summary.txt`, every check one PASS/FAIL line):

| area | what was checked | result |
|---|---|---|
| regression | 3 build types (RelWithDebInfo, Release, Debug) × 29 suites, 0 warnings; Phase 0 (touch) and Phase 1 (book) outputs byte for byte (SHA-256); desk repeatable, sharded lockstep == single-threaded | pass |
| determinism | all five algos run twice in each fill model: every output file identical | pass |
| integration | conservative fill rules, sell side, parent limit price, order delay + impact, periodic, a 70-day repeat: invariants hold on every pipeline-day | pass |
| journal | 34 journals replayed: every rebuilt OMS holds its invariants; rebuilt bought (159,400) == the run's filled | pass |
| risk | binding open-order limit (925 refusals), zero collar (2,310 refusals, 0 filled), loss kill switch tripped, persisted across a restart (0 filled), reset by command, trading resumed | pass |
| network failure injection | 12 two-process scenarios: loss on one or both lines, retransmission, snapshot fallback, **stale feed** (no recovery service), up to 5 connection cuts, orders left resting across cuts, multicast, threads, anonymous protocol. In each, the exchange's own counts of orders, fills and shares equal the OMS rebuilt from the journals; no ClOrdID accepted twice | pass |
| concurrency | `--threads mt --lockstep` == single-threaded in both models; free-running spin / yield / block with 64-slot rings; paced | pass |
| desk stress | 1, 10, 50, 100, 500 instruments × single / sharded, with loss; 100 instruments with account gross Rs 1 crore, 8 open orders, 2% loss, 16-update buffers (246,639 of 247,273 risk decisions refused at account level, 1 recovery-buffer overflow, 17 instruments ended stale): ledger == OMS == risk everywhere | pass |
| sanitizers | ASan + UBSan: every suite and 8 program runs; TSan: threaded suites and multithreaded runs | no reports |
| TCA | `tools/tca.py all`: 85 backtest runs (5 algos × 17 scenario/model experiments) + 5 latency runs; every metric recomputed from raw fills and bars and reconciled against the C++ logs (141,115 checks, 0 problems); results byte-identical to Phase 8; 15 Python unit tests | pass |

**Release-build benchmarks** (this machine, see methodology; `results/final/bench/`):

| measurement | p50 | p99 | source |
|---|---:|---:|---|
| in-process tick-to-trade, touch model (5 runs) | 271–301 ns | 461–581 ns | `profile/latency_touch_*.txt` |
| in-process tick-to-trade, book model (5 runs) | 751–831 ns | 1.69–2.66 µs | `profile/latency_book_*.txt` |
| two processes, UDP + TCP at 2,000 ticks/s (5 runs) | 54–70 µs | 110–208 µs | `net/net_poll_*.txt` (¹) |
| same with `--rx-wait spin` (one core at 100%) | 41–80 µs | 100–737 µs | `net/net_spin_*.txt` (¹) |
| risk `check_and_reserve` (incl. ~20 ns clock read) | 60 ns | 100 ns | `bench_risk.txt` |
| feed handler / TWAP decision / OMS order + ACK + 2 fills | 4.8 / 9.4 / 71 ns per op | | validation run of `bench_hotpath` |
| synthetic book refresh per tick (5 + 5 levels, recorded ticks) | 692 ns | 1.45 µs | `bench_hotpath.txt` (²) |
| order book add / match (1–3 makers) / cancel (random, full book) | 70 / 161 / 220 ns | 110 / 912 / 711 ns | `bench_book.txt` |
| SPSC ring throughput (padded / false sharing / mutex queue) | 57.5 / 25.9 / 7.4 M msg/s | | `bench_spsc.txt` |
| journal append (mapped, ext4) / with `msync` per record | 210 ns / 1.07 ms | 240 ns / 3.2 ms | `bench_recovery.txt` |
| A/B arbiter per packet / TCP retransmit of 1–1,000 ticks | 4.6–6.3 ns / 93–144 µs | – / 208–335 µs | `bench_recovery.txt` |
| reconnect + logon + resume / + reconcile 100 UNCERTAIN orders | 75 / 313 µs | 121 / 367 µs | `bench_recovery.txt` |

(¹) Measured separately with the same Release build options just before the B20 fix, which changes only the
multithreaded gateway; these runs are single-threaded. (²) `bench_hotpath` did not find the recorded ticks from its
work directory in the validation run; it was re-run alone with `--data`, on battery power, where its other rows came
out about 1.2× slower than in the validation run. The other `bench_hotpath` figures are from the validation run.

What the numbers say: the trading logic costs tens of nanoseconds per stage. In-process tick-to-trade is dominated
by the simulated exchange's synthetic depth refresh, which runs on the same thread. Across processes, the
microseconds are system calls and wake-ups (`docs/PERFORMANCE.md`: perf, strace and paired runs).

**Execution results** (6 days, buy 5,000 shares 09:30–15:00, conservative fill rules; `results/phase7/summary.md`,
`results/phase8/tca_summary.md`):

| | TWAP | VWAP | POV | iceberg | passive |
|---|---:|---:|---:|---:|---:|
| completion | 100% | 100% | 98.1% | 61.3% | 100% |
| shortfall vs arrival, unfilled charged (bp) [95% CI] | −26.0 [−77, +29] | −25.4 [−79, +29] | −24.8 [−79, +32] | −22.7 [−63, +25] | −21.9 [−73, +32] |
| paired vs TWAP (bp), Holm p | – | +0.6, 1.00 | +1.2, 1.00 | +3.3, 1.00 | +4.1, 0.25 |

No strategy is shown better than another: 6 days cannot support it (the smallest possible sign-flip p-value is
0.031, and none survives correction). The −26 bp is RELIANCE falling that week, not skill; the same schedules cost
+50 to +90 bp on rising synthetic days. Execution quality (cost against a benchmark for a given order) is not
trading profitability.

![cumulative target vs execution](results/phase8/plots/cumulative_target_vs_execution.png)

## Benchmark methodology

- **Machine:** laptop, AMD Ryzen 7 6800H, WSL2 VM with 4 vCPUs (kernel 6.18 microsoft-standard), g++ 15.2. Release
  = `-O3 -DNDEBUG`; RelWithDebInfo = `-O2 -g`. No isolated cores; host processes share them; loopback networking only.
- **Boundaries** (`--latency`, [architecture §4](docs/architecture.md#4-tick-to-trade-flow)): tick-to-trade starts at the
  UDP receive wake-up (`rx_ns`) or, in-process, at pipeline entry, and ends when the order send returns. Order round
  trip runs from risk passed to the first ACK/REJECT read back. Clock: `steady_clock` via the vDSO, ~20–30 ns per
  read, inside every interval.
- **Recording:** preallocated per-stage sample buffers, no allocation or I/O while recording, percentiles computed
  after the run (nearest rank). p99.9 and max are quoted only where a stage has thousands of samples.
- **Workload:** the committed `data/RELIANCE_1m.csv` (2,625 ticks, 7 days), `--repeat N` for longer synthetic
  replays, a seeded synthetic multi-instrument workload for the desk. Same inputs every run.
- **Repetition and pairing:** 5 runs per configuration. Before/after comparisons are paired and alternated on the
  same machine state (`tools/paired_latency.sh`), because this laptop's clock throttles between runs.
- **Micro-benchmarks** (`bench/`): results go through an `asm volatile` sink so the compiler cannot delete the work.
  Inputs are the recorded ticks where it matters: a synthetic input once made a rejected optimization look 39%
  faster.
- **Profilers:** perf (user-space hardware counters only under WSL2), strace, `/usr/bin/time`. Sanitizer builds are
  for correctness only, never timed.

## Limitations

- **Data:** one stock, about 7 trading days of free 1-minute OHLCV bars; one tick per bar; bid/ask = close ± a
  modelled half spread. Every statistic rests on 6–7 days.
- **Fill model:** the book's depth is synthetic (per level `max(100 shares, 1% of bar volume)` by default). Taken
  liquidity returns next tick unless `--impact-bps` is set. Resting orders have no real queue position. Results
  describe the model and are sensitive to its parameters.
- **Exchange:** one instrument over the network (the multi-instrument desk is in-process). Sessions live in memory,
  so an exchange restart makes clients halt by design. No native iceberg, no auctions, no circuit limits.
- **Risk:** per-pipeline accounts in `mini_oms` (a shared account is tested, not wired in). The kill switch blocks
  new orders but does not cancel working ones. Gross exposure is re-valued only at decisions.
- **Recovery:** a snapshot is the latest top-of-book tick, so the volume of skipped ticks is lost. The journal does
  not hold risk state (the kill switch has its own state file).
- **Threads:** measured on 4 shared vCPUs. Free-running results depend on scheduling; only lockstep is exact. The
  threaded path has no allocation-counting test.
- **Measurement:** WSL2 on a laptop, loopback only, frequency throttling. The shape of the costs (code vs kernel) is
  trustworthy; the absolute numbers are not what dedicated hardware would show.
- **Protocols:** this project's own. The concepts follow FIX (ClOrdID, ExecID, CumQty, LeavesQty), but this is not
  FIX and not any exchange's protocol.

## Future improvements

- Measure on bare-metal Linux with isolated, pinned cores before drawing conclusions about threads or busy polling;
  then kernel bypass (Onload, DPDK, AF_XDP) on a NIC that supports it.
- Replace synthetic depth with recorded order book data; more symbols and months of history for VWAP profiles and
  for statistics that can separate strategies.
- Exchange-side journal so sessions survive an exchange restart; cancel-all on a kill-switch trip; one account across
  pipelines in `mini_oms`.
- Networked multi-instrument market data and order entry; account-sharded risk or credit allocation instead of one
  risk thread; native iceberg support in the exchange.
- A flat array for the synthetic book refresh (~600 ns of in-process book tick-to-trade); a table-driven CRC.

## Documentation

| doc | contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | full design: components, wire formats, flows, ownership, every phase's design (§1–§21) |
| [docs/order_lifecycle.md](docs/order_lifecycle.md) | states, races, identifiers, accounting, invariants, recovery, journal |
| [docs/network_protocol.md](docs/network_protocol.md) | market data, recovery, order entry, session layer, fault injection |
| [docs/risk_management.md](docs/risk_management.md) | controls, reservations, atomicity, over-execution layers, kill switch |
| [docs/concurrency.md](docs/concurrency.md) | SPSC ring, memory ordering, wait policies, determinism, measured trade-offs |
| [docs/execution_algorithms.md](docs/execution_algorithms.md) | the five algorithms, look-ahead guards, evaluation, C++ design |
| [docs/PERFORMANCE.md](docs/PERFORMANCE.md) | profiling, investigations, kept and rejected optimizations |
| [docs/INTERVIEW_PREP.md](docs/INTERVIEW_PREP.md) | pitch, walkthrough, tick-to-trade trace, 66 questions with answers |
| [docs/INTERVIEW.md](docs/INTERVIEW.md) | per-phase interview notes in depth |
| [docs/BASELINE.md](docs/BASELINE.md), [docs/UPGRADE_ROADMAP.md](docs/UPGRADE_ROADMAP.md) | Phase 0 baseline; bugs (B1–B20) and phases |
| [results/analysis.md](results/analysis.md), [IMPLEMENTATION_PROGRESS.md](IMPLEMENTATION_PROGRESS.md) | every measurement; phase-by-phase record |

## Project layout

```
include/, src/   one header + source per component; programs: main.cpp (mini_oms), exchange_main.cpp, desk_main.cpp
tests/           29 C++ test suites (ctest), real UDP/TCP over localhost and real threads; tests/python (TCA unittest)
bench/           bench_book, bench_recovery, bench_risk, bench_spsc, bench_hotpath
tools/           demo.sh, final_validation.sh, check_two_process.py (final phase);
                 run_baseline.sh, paired_latency.sh, phase*_*.sh (per-phase measurement); asan_tests.sh, tsan_tests.sh;
                 analyze.py, tca.py + tca_config.json, phase*_summary.py (Python analysis); fetch_data.py
data/            committed 1-minute bars
results/         baseline/, phase1/ ... phase9/, final/ (validation, benchmarks), analysis.md, plots/
```

## Status

Original build phases 0–7 (layout, core types, the five boxes, TWAP/VWAP, UDP feed, TCP orders, latency,
analysis), then the upgrade programme, each phase with tests, measurements and documentation
(`IMPLEMENTATION_PROGRESS.md`):

- [x] Upgrade 0: audit and verified baseline (`docs/BASELINE.md`)
- [x] Upgrade 1: shared limit order book and matching engine
- [x] Upgrade 2: order lifecycle, cancel/replace, protocol v3
- [x] Upgrade 3: session layer v4, reconnect and reconciliation, journal, market-data recovery, multicast
- [x] Upgrade 4: pre-trade risk engine with reservations, limits, decision log, persistent kill switch
- [x] Upgrade 5: optional five-thread pipeline over SPSC rings, wait policies, lockstep
- [x] Upgrade 6: multi-instrument, multi-client desk with account-level risk and sharding
- [x] Upgrade 7: POV, iceberg, passive; VWAP profiles; look-ahead guards; strategy comparison
- [x] Upgrade 8: transaction cost analysis: models, scenarios, walk-forward, paired statistics, reconciliation
- [x] Upgrade 9: performance engineering: profiles, investigations, mapped journal, spin options, ASan + UBSan
- [x] Final: day-end invariants in every pipeline, cross-process reconciliation, full validation, B20 fixed, docs
