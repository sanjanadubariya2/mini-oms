# Baseline (Phase 0)

> **Frozen Phase 0 reference.** Later phases compare against these numbers; they are not updated. Phase 1 measurements:
> `results/analysis.md` and `results/phase1/`. Re-run with `FILL_MODEL=touch|book OUT=<dir> bash tools/run_baseline.sh`
> (the script refuses to overwrite `results/baseline/`).

The verified reference point for every later upgrade. All numbers on this page were measured on
2026-12-19 by `tools/run_baseline.sh` at commit `21df30e`, plus the Phase 0 tooling and docs (no C++
source changes). Raw outputs are in [`results/baseline/`](../results/baseline/); the generated summary is
[`results/baseline/summary.md`](../results/baseline/summary.md).

**What this is:** a simulator replaying historical 1-minute bars against an exchange that is a program in this
repository. Latency is measured on a laptop inside a WSL2 VM over loopback. These numbers describe *this
simulator on this machine*; they are not exchange or production latencies.

## 1. Reproduce

```bash
# WSL / Linux, from the project root
REPS=5 bash tools/run_baseline.sh     # ~4 minutes; rewrites results/baseline/
```

The script:
1. builds `RelWithDebInfo` (`build/`), `Release` (`build-release/`) and `Debug` (`build-debug/`);
2. runs all 15 ctest suites in each configuration;
3. captures the deterministic outputs and checks them against repeat runs, every build type and `results/phase3.txt`;
4. repeats the in-process `--latency` run 5× per build type;
5. runs the two-process UDP+TCP system: A/B lines with no loss, packet loss with 3 seeds, a replay-rate sweep, and 5 repetitions at 10,000 ticks/s.

To compare a later phase: re-run the script, then `cd results/baseline/deterministic && sha256sum -c SHA256SUMS`
(against the copy committed with this baseline). The latency tables below are the reference values.

## 2. Environment

| | |
|---|---|
| host CPU | AMD Ryzen 7 6800H (8 cores / 16 threads), laptop |
| host OS | Windows 11 Home, 15.3 GB RAM |
| VM | WSL2, kernel 6.18.33.2-microsoft-standard-WSL2, Ubuntu 26.04.1 LTS |
| VM resources | 4 vCPUs (2 cores × 2 threads as presented), 9 GiB RAM |
| clock source | `tsc`; `steady_clock` read ≈ 20–30 ns (`clock_overhead_ns`, median of 10,001 pairs) |
| compiler | g++ 15.2.0 (Ubuntu 15.2.0-16ubuntu1), `-std=c++17`, no extensions |
| build system | CMake 4.2.3 |
| Python | 3.14.4 (WSL, summary script); Windows `.venv` for `tools/analyze.py` |
| CPU control | none: no core pinning, no `isolcpus`, no governor control (not available in WSL2), laptop power plan unknown |

| configuration | flags (from `CMakeCache.txt`) | warnings | tests |
|---|---|---:|---|
| RelWithDebInfo (default) | `-O2 -g -DNDEBUG` | 0 | 15/15 passed (0.98 s) |
| Release | `-O3 -DNDEBUG` | 0 | 15/15 passed (0.86 s) |
| Debug | `-g` (no optimisation, asserts on) | 0 | 15/15 passed (0.71 s) |

Warning set on all targets: `-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion`.

## 3. Workload

| | |
|---|---|
| data | `data/RELIANCE_1m.csv`: 2,625 one-minute bars, 7 trading days (2026-12-10 → 2026-12-18), committed |
| tick model | one tick per bar: `last = close`, `bid/ask = close ∓ 5 paise` (synthetic) |
| algos | TWAP and VWAP, buy 5,000 shares/day, window 09:30–15:00 IST, 5-min buckets, max child 500, VWAP lookback 5 days |
| pipelines | TWAP 7 days + VWAP 6 days (no history on day 1) = 13 pipelines; 4,875 pipeline-ticks; 858 child orders |
| fill model | baseline `ExchangeSim`: every order fills in full at the touch; non-crossing limits rest (unused by the algos) |
| network | loopback, UDP market data on 1 or 2 ports, one TCP order session per pipeline |

Timing boundaries for each stage are in [architecture.md §4](architecture.md#timing-boundaries---latency-exactly-as-implemented-in-pipelinecpp).
Two of them differ from how the README described them:
- **strategy** includes `OMS::view()`.
- **order round trip** starts when risk passes, *before* `send()`. Over TCP it therefore includes the ~20 µs send syscall.

## 4. Deterministic replay

| check | result |
|---|---|
| file mode, 2 runs × 3 build types: stdout and all fill CSVs byte-identical | **yes** (6/6) |
| file mode stdout == `results/phase3.txt` (committed in Phase 3) | **yes** |
| `--algo periodic` (Phase 2 strategy) | 52 intents, 33 orders/fills, kill switch at 2026-12-16 12:34 IST, 330 sh @ Rs 1281.58, P&L Rs −8,440.50 (unchanged since Phase 2) |
| two processes at 500 ticks/s, tables == file mode | **no, not reliably**: 1–58 late fills per run (see §7) |

SHA-256 of the reference outputs (`results/baseline/deterministic/SHA256SUMS`):

```
13e7c14f8d046235fe6c6cc7bac4145ea66d175f76c400b092818b6980daf697  twap_vwap_stdout.txt
7d26b54faa91423931d8d92813ca84c8b49a99e281797963dc60a37903b2d06b  algo_days.csv
30630f4d167dd3cf582cad922c107c66e0bcc901c5d9c1cf6716f4cfdbbb2d2f  fills_twap.csv
15fbebfb48cabdea1ea98b7c19945918a8999caf63efa6452cd6ea81ea5b5ee8  fills_vwap.csv
02e07c1598bcfe89faff80f499e18700aa841ca4ab12d52e0a8d8dd75839a8dd  periodic_stdout.txt
e8b3a57a13c1e30f771c4bce3cce014bbe898e71dac3c910d2358fca406af01c  fills_periodic.csv
```

## 5. Algorithm results (file mode, deterministic)

| | TWAP | VWAP |
|---|---:|---:|
| days run | 7 | 6 |
| child orders | 462 | 396 |
| filled | 35,000 / 35,000 | 30,000 / 30,000 |
| rejects / anomalies / unsettled | 0 / 0 / 0 | 0 / 0 / 0 |
| cost vs market VWAP, mean over its own days | +1.5 bps | −2.9 bps |
| cost vs market VWAP, 6 common days | −3.3 bps (sd 2.0) | −2.9 bps (sd 4.2) |
| tracking gap vs market volume curve (6 days) | 5.0 pp | 6.8 pp |

`tools/analyze.py` recomputes market VWAP, arrival mid, average fill price, quantities and order counts from the
raw bars and fills and matches the C++ output to the paisa (exit code 0).

## 6. Latency: in-process (file feed), nanoseconds, median of 5 runs

Clock read (~20–30 ns) is inside every interval, so 30 ns is the floor.

| stage | n | RelWithDebInfo p50 / p99 | Release p50 / p99 | Debug p50 / p99 |
|---|---:|---:|---:|---:|
| feed handler | 4,875 | 30 / 31 | 30 / 31 | 30 / 60 |
| strategy (+ `OMS::view`) | 4,875 | 30 / 60 | 30 / 60 | 150 / 241 |
| risk check | 858 | 30 / 31 | 30 / 31 | 70 / 130 |
| order send (+ in-process match) | 858 | 60 / 611 | 50 / 602 | 130 / 1,452 |
| **tick-to-trade** | 858 | **181 / 921** | **170 / 801** | **531 / 2,505** |
| order round trip | 858 | 90 / 1,132 | 80 / 942 | 391 / 2,355 |

Across the 5 runs, p99 tick-to-trade ranged 881–1,282 ns (RelWithDebInfo), 712–882 (Release) and 2,054–2,565 (Debug).
Maxima range from 2 µs to 148 µs: one-off preemptions in the VM, not reproducible per run.

## 7. Two processes (UDP market data + TCP orders, RelWithDebInfo)

### Latency at 10,000 ticks/s, nanoseconds, median of 5 runs

| stage | p50 | p90 | p99 | p99 range over runs |
|---|---:|---:|---:|---:|
| md receive → pipeline | 4,168 | 37,452 | 87,580 | 66,749–313,326 |
| feed handler | 30 | 81 | 130 | 111–190 |
| strategy | 80 | 240 | 370 | 341–391 |
| risk check | 80 | 130 | 241 | 181–391 |
| order send (TCP `send`) | 22,654 | 39,737 | 59,686 | 55,257–90,325 |
| **tick-to-trade** | **40,618** | 60,748 | 108,229 | 88,521–241,404 |
| order round trip (incl. send) | 69,565 | 107,287 | 183,465 | 142,001–302,896 |

### Packet loss: 5% random loss per line, 2,625 ticks

| seed | one line: lost | A + B lines: lost |
|---:|---:|---:|
| 1 | 126 | 8 |
| 2 | 137 | 3 |
| 3 | 125 | 8 |

Expected if the two lines drop independently: 2,625 × 0.05 = 131 for one line, and 2,625 × 0.05² ≈ 6.6 for both. Measured values agree.

### Late fills vs replay rate (orders filled on a later tick than decided, of 858)

| rate | time per tick | late fills | runs |
|---:|---:|---:|---|
| full speed | ~0 | 858 (100%) | 2 of 3 runs. 1 run **failed**: exchange exited before a later day connected (bug B6) |
| 20,000/s | 50 µs | 557 (64.9%) | 1 |
| 10,000/s | 100 µs | 253–398 (29.5–46.4%) | 5 |
| 2,000/s | 500 µs | 18 (2.1%) | 1 |
| 500/s | 2 ms | 1, 2, 3, 4, 12, 58 | 6 runs (3 single line, 3 A/B) |

## 8. README claims checked against this baseline

| claim (README / INTERVIEW before Phase 0) | measured | verdict |
|---|---|---|
| 15 test suites pass | 15/15 in all 3 build types | ✔ |
| file-mode results reproduce exactly | byte-identical across runs and -O0/-O2/-O3 | ✔ |
| tick-to-trade p50 ~190 ns in-process | 181 ns (Release 170) | ✔ |
| `-O0` tick-to-trade ~540 ns | 531 ns | ✔ |
| strategy p50 40 ns | 30 ns | ✔ (within clock resolution) |
| TCP send p50 ~27 µs; tick-to-trade 45 µs over UDP+TCP | 22.7 µs; 40.6 µs | ✔ (same order) |
| order round trip ~38–40 µs | 69.6 µs p50 (includes the send) | ✘ wrong definition and value: corrected |
| one line at 5% loss loses ~140 | 125–137 | ✔ |
| A/B at 5% each loses ~3 | 3–8 (expected ≈ 6.6) | ✘ too optimistic: corrected |
| late fills 10k/s ~25–45% | 29.5–46.4% | ✔ |
| late fills 20k/s ~67% | 64.9% | ✔ |
| late fills 2k/s ~0.2% | 2.1% | ✘ corrected |
| 500/s: 0 late fills, results identical to in-process | 1–58 late fills per run; average prices differ by up to 10 paise (≤ 0.8 bps) | ✘ corrected |
| full speed: 100% late | 100% when it completes; 1 in 3 runs aborted | ✘ bug B6 |
| zero heap allocations in steady state | `test_hot_path` passes in all 3 build types | ✔ |
| TWAP −3.3 / VWAP −2.9 bps, tracking 5.0 / 6.8 pp | identical (deterministic) | ✔ |

## 9. Caveats on these measurements

- **Virtualised laptop.** WSL2 adds a hypervisor, and loopback networking goes through the VM's kernel. Turbo,
  power state and other Windows activity are uncontrolled. Compare medians across runs, and treat maxima as noise.
- **The 4 vCPUs are shared by both processes**, and nothing is pinned. The exchange and the trading process can preempt each other.
- **The data file is on the Windows drive** (`/mnt/c`, 9p filesystem). Loading it is slow (~30 ms), but it happens before
  any timed interval and doesn't affect the latency numbers.
- **Timing perturbs what it measures**: `--latency` adds ~7 clock reads per tick. Late-fill counts with and without
  `--latency` overlap (run-to-run variance dominates).
- **Late fills depend on scheduling.** They vary 1.5× between identical runs at 10k/s and from 2 to 58 at 500/s.
  Compare distributions, not single runs.
