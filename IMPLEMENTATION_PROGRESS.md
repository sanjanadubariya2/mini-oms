# Implementation progress

Upgrade programme for the mini_oms simulator. The simulator replays historical data against a local exchange
process; it never connects to a real market. One phase at a time, and each phase ends with a report.

| phase | title | status | completed |
|---|---|---|---|
| 0 | Audit and verified baseline | **done** | 2026-12-19 |
| 1 | Limit order book and matching engine | next (assigned) | – |
| 2–6 | proposed, see [docs/UPGRADE_ROADMAP.md](docs/UPGRADE_ROADMAP.md) | not assigned | – |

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

## Outstanding

- [ ] Phase 1: limit order book (`ExchangeSim` replacement with selectable regression mode), fixes B1, B2.
- [ ] B3–B8 and P1–P5 are assigned to proposed phases in the roadmap.
- [ ] Commit Phase 0 (not done by the assistant): `git add -A && git commit -m "Upgrade Phase 0: audit and verified baseline"`,
      optionally `git tag baseline-phase0`.
