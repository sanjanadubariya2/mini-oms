# Performance engineering (upgrade Phase 9)

How mini_oms was profiled, what was investigated, what was changed and what was rejected, with every
number measured on this machine. Raw outputs are in `results/phase9/`. This is a simulator on a laptop
VM: the numbers show the method and the relative effects, not what the design would do on a tuned
server, and nothing here is an exchange or production measurement.

## 1. Machine, builds and measurement boundaries

| | |
|---|---|
| CPU | AMD Ryzen 7 6800H, 4 vCPUs given to WSL2 (no isolated cores, SMT siblings shared with Windows) |
| OS | WSL2, kernel 6.18.33.2-microsoft-standard-WSL2, clocksource tsc (constant, nonstop) |
| Compiler | g++ 15.2; `build/` RelWithDebInfo (`-O2 -g`), `build-release/` Release (`-O3`) |
| Profilers | perf 7.0 (`cycles:u`, `instructions:u`, branch, cache and L1 counters work in user space; `perf_event_paranoid` 2, so no kernel samples), strace 6.19, `/usr/bin/time -v`, valgrind 3.26 |

The profilers were not installed and there was no `sudo`, so they were unpacked from the Ubuntu
packages into `~/proftools` (`apt-get download` + `dpkg-deb -x`; `~/proftools/env.sh` sets `PATH`,
`LD_LIBRARY_PATH` and `VALGRIND_LIB`). `tools/phase9_profile.sh` sources it if present.

**Boundaries** (the `--latency` stages, `include/latency.h`, all from one `CLOCK_MONOTONIC` read through
the vDSO, ~20 ns each):

- *tick-to-trade*: pipeline entry (file feed) or packet read after `poll()` returned (UDP) → the order's
  send returned. Only ticks that send an order are counted (858 of 4,875 per run).
- *order round trip*: send → its first report applied. In-process orders: the simulated exchange runs
  inside the send, so this is mostly the matching engine.
- Stages: feed handler, strategy, risk check, order send, md receive → pipeline (UDP only).
- With `--pace-tps`, latency starts at each tick's *scheduled* time, so falling behind counts.

**Workload.** The recorded week (2,625 one-minute bars of RELIANCE → 4,875 algo-ticks across TWAP and VWAP),
`--repeat 40` (105,000 ticks) for counters and flat profiles. Warm-up: the stage recorder keeps every
sample, so the first ticks of a run are in the percentiles; with 4,875 samples p99.9 is ~5 samples and
"max" is one, so only p50 and p99 are compared between builds. Micro-benchmarks (`bench_hotpath`, `bench_book`,
`bench_recovery`, `bench_spsc`) run a warm-up of n/10 operations (≤ 10,000), and every result goes through
`keep()` (an empty `asm volatile` with a `"memory"` clobber), so the compiler cannot delete the work.
Comparisons between two builds are *paired*: the two binaries alternate run by run (`tools/paired_latency.sh`)
so that background load and clock drift cancel within a pair.

## 2. Where the time goes (profile of the Phase 8 code)

`tools/phase9_profile.sh results/phase9/before` (RelWithDebInfo, 5 runs each):

| | touch fill model | book fill model |
|---|---:|---:|
| tick-to-trade p50, 5 runs (ns) | 211–230 | 812–901 |
| feed / strategy / risk / send p50 (ns) | 20 / 30 / 70 / 60 | 30 / 31 / 70 / 140 |
| order round trip p50 (ns) | 90 | 170 |
| `--repeat 40`: task-clock, cycles | 73 ms, 145 M | 288 ms, 530 M |
| instructions, IPC | 390 M, 2.7 | 1.25 G, 2.4 |
| branch misses | 158 k of 66 M (0.24%) | 569 k of 243 M (0.23%) |
| L1-dcache load misses | 3.4 M of 110 M (3.1%) | 6.4 M of 449 M (1.4%) |
| context switches, CPU migrations | 0, 0 | 0, 0 |
| max RSS, minor faults (`time -v`) | – | 54 MB, 41 k |

The stages of a book run add up to ~270 ns of an ~870 ns tick-to-trade. The rest is the exchange's
synthetic-depth refresh, `MatchingEngine::on_tick`, which runs inside the window because the in-process
gateway passes each tick to the engine before the strategy sees it (`pipeline.cpp`). Every tick it cancels
the 10 synthetic orders (5 levels a side) and adds 10 new ones. Flat profile (`perf record cycles:u`, book):
`submit_synthetic` 9.6%, `OrderBook::add` 3.9%, `match` 3.9%, pmr pool `do_deallocate` 3.4%, red-black tree
insert 3.2% and erase 3.2%, `erase_level_if_empty` 3.2%, `cancel` 2.5%, then `AlgoSession::on_tick` 2.3%.
In touch mode the top entries are `bucket_volumes` (daily planning, not per tick), `AlgoSession::on_tick`
and `target_at` (a binary search over 66 steps, ~10 ns).

Per-component costs, `bench_hotpath` (Release, n = 100,000, ns/op | p50 | p99):

| operation | ns/op | p50 | p99 |
|---|---:|---:|---:|
| `MatchingEngine::on_tick` (refresh 5+5), recorded ticks | 606–613 | 601–611 | 1,203–1,293 |
| encode + decode NewOrder (31 B) | 26.4 | 50 | 60 |
| StreamDecoder: next + decode ExecReport | 25.9 | 40 | 221 |
| make + decode market-data packet | 23.5 | 41 | 51 |
| `FeedHandler::on_tick` | 3.7–7.5 | 20–31 | 31–50 |
| TWAP `on_market` (66 steps) | 8.2 | 30 | 40 |
| OMS: new order + ACK + 2 fills | 71.4 | 100 | 170 |

(Refresh: the two settled runs of three; the first, cold, was 1,318 / 732 / 1,783. p50/p99 of a single
operation include one clock read, ~20–30 ns.) Serialization and decoding are tens of
nanoseconds. Two system boundaries are microseconds: the order journal's `write()` per record (§4.1) and,
with two processes, every socket call (§3.6).

Two-process run (`strace -c -f`, UDP A/B feed + TCP orders, 2,000 ticks/s): mini_oms made 12,877
`recvfrom` calls of which 6,753 returned EAGAIN (the receiver drains each socket until it is empty), 871
`sendto` and 517 `poll`; the exchange 6,124 `sendto`, 3,752 `ppoll`, 1,750 `recvfrom`. Under strace each call
costs 15–31 µs (strace's own overhead); the stage timers below are the real costs.

## 3. Investigations (`tools/phase9_experiments.sh`, raw CSVs in `results/phase9/exp/`)

### 3.1 Optimization levels and inlining

Seven builds of the same tree (`-DCMAKE_BUILD_TYPE=None`, flags as listed, `-DNDEBUG`), each run 3× per fill
model. Every build produced byte-identical fills (one checksum per fill model across all seven), so the
flags change speed only.

| flags | binary | t2t p50 touch / book (median of 3, ns) | refresh ns/op | codec ns/op | OMS ns/op |
|---|---:|---:|---:|---:|---:|
| `-O0` | 1.82 MB | 1,042 / 9,118 | 5,917 | 89.3 | 386.9 |
| `-O1` | 555 KB | 230 / 871 | 479 | 26.1 | 61.4 |
| `-O2` | 611 KB | 350 / 891 | 411 | 34.7 | 104.4 |
| `-O2 -fno-inline` | 1.38 MB | 391 / 2,665 | 1,639 | 37.2 | 103.7 |
| `-O3` | 677 KB | 271 / 712 | 379 | 20.8 | 70.7 |
| `-O3 -march=native` | 689 KB | 221 / 861 | 416 | 18.5 | 49.6 |
| `-O3 -flto` | 559 KB | 290 / 1,042 | 350 | 11.4 | 82.8 |

- `-O0` is 4–10× slower; beyond `-O1` end-to-end tick-to-trade differences are inside the run-to-run noise
  (3 runs; book p50 712–1,042 across `-O1`…LTO).
- **Inlining matters most**: `-fno-inline` makes the refresh 4× slower and book tick-to-trade 3×, and the binary
  *bigger* (every `inline` template and accessor emitted out of line). The order book's `std::map`, pmr and
  slot code is all small functions.
- LTO halves the codec (`encode`/`decode` live in a .cpp; LTO inlines them across translation units) but shows
  no end-to-end gain. `-march=native` helps the OMS micro-benchmark only.
- Kept: RelWithDebInfo (`-O2 -g`) for measurements, as in every earlier phase, Release (`-O3`) for benchmarks.
  No flag change is justified by an end-to-end result, and `-march=native` makes the binary non-portable.

### 3.2 CPU affinity

`taskset -c 3` vs unpinned, book, `--repeat 10`, 5 alternating runs: tick-to-trade p50 641 vs 601, p99 1,864 vs
1,844 (medians); 0 context switches and 0 CPU migrations in *both*. A single busy thread on an otherwise idle
4-vCPU VM is not migrated, so pinning has nothing to fix. It matters for the threaded pipeline (`--cpus`, Phase 5),
and only with cores the hypervisor does not also use, which WSL2 cannot provide.

### 3.3 Busy polling vs sleeping: the threaded pipeline

`--pace-tps 2000`, book, single-threaded vs `--threads mt` with each wait policy (3 runs, medians):

| | t2t p50 | t2t p99 | CPU | voluntary / involuntary switches |
|---|---:|---:|---:|---:|
| single-threaded | 10.6 µs | 75 µs | 9% | 2,677 / 19 |
| mt, spin | 14.0 µs | 14.5 ms | 346% | 2,528 / 8,581 |
| mt, yield | 14.3 µs | 9.8 ms | 360% | 2,657 / 32,016 |
| mt, block | 128 µs | 1.8 ms | 31% | 13,597 / 324 |

Five spinning threads plus the pacer on 4 vCPUs are descheduled (thousands of involuntary switches), which
puts milliseconds into the tail; blocking hand-offs cost ~30 µs each and four of them sit between packet and
order. Same conclusion as Phase 5, now with context-switch counts: on this machine one thread is best.

### 3.4 Sleeping between ticks: the single thread (new option, §4.2)

The paced single-threaded run above has a 10.6 µs tick-to-trade against 0.8 µs unpaced, although
`wait_until_ns` spins the last ~100 µs before each tick. Its stages are all slower: strategy 180 vs 40 ns, risk
1,292 vs 80 ns, send 1,964 vs 171 ns. Hypothesis: the `nanosleep` itself (kernel entry, a context switch, and
on WSL2 an idle vCPU that exits to the hypervisor; the VM-entry mitigations flush L1D and branch predictors)
leaves caches and predictors cold. Test: spin the whole gap (`--pace-wait spin`). Two processes over UDP +
TCP the same way (`--rx-wait spin`). 3 runs each, medians, 2,000 ticks/s:

| p50 | paced: sleep | paced: spin | UDP+TCP: `poll` sleeps | UDP+TCP: spin |
|---|---:|---:|---:|---:|
| strategy | 180 ns | 60 ns | 210 ns | 40 ns |
| risk | 1,292 ns | 541 ns | 1,012 ns | 401 ns |
| order send | 1,964 ns | 1,032 ns | 26.5 µs | 8.4 µs |
| tick-to-trade | 11.1 µs | 5.9 µs | 52.5 µs | 26.1 µs |
| tick-to-trade p99 | 201 µs | 45 µs | 180 µs | 116 µs |
| CPU | 9% | 98% | 5% | 67% |

Spinning halves tick-to-trade and cuts the strategy and risk stages 2–5×, for a whole core. It does not get
back to the unpaced 40 / 80 ns: something other than our own sleep still cools the core between ticks 500 µs
apart (the hypervisor scheduling host work on it is the likely candidate; it cannot be observed from inside
WSL2). Kept as options, default unchanged (sleeping): the right choice depends on whether a core can be
dedicated.

### 3.5 TCP_NODELAY (Nagle's algorithm)

Experiment knob: `MINI_OMS_TCP_NAGLE=1` leaves Nagle on in `set_nodelay` (`src/tcp.cpp`; read once; never set
in normal use). Two processes, TCP orders, 2,000 ticks/s, 3 runs each (medians): tick-to-trade p50 57.0 µs
NODELAY vs 52.1 µs Nagle, order round trip 89.5 vs 83.3 µs, p99 within the run-to-run spread. No effect at this
workload. Nagle only holds a small segment while an earlier one is unacknowledged; orders are hundreds of
microseconds apart, and on loopback the acknowledgement comes back in microseconds, so nothing is ever held. It
would matter on a real network, where the exchange's back-to-back ACK and FILL writes (one `write()` each, as
here) could meet the peer's delayed ACK. `TCP_NODELAY` stays set.

### 3.6 poll vs epoll; blocking vs nonblocking

Each process watches 2–4 descriptors (two UDP lines, one order or recovery connection, the listener).
`poll()` cost is linear in descriptors and the kernel work per call is dominated by the wake-up, so `epoll`
(constant per ready descriptor, but an extra `epoll_ctl` per change) has nothing to win at four descriptors;
it would at hundreds (the exchange with many sessions). Not changed, not benchmarked: no workload here
justifies it.

All sockets are nonblocking with `poll()` for readiness. The drain pattern costs one EAGAIN read per wake-up
(6,753 of 12,877 `recvfrom`). Batching with `recvmmsg()` removes it; measured end to end, the md receive →
pipeline stage did not improve (p50 5.3–6.1 µs before, 6.1–6.2 µs after, 3 runs each), so it was reverted
(§5). Blocking sockets would remove `poll()` but cannot wait on two lines and a TCP session at once without
threads.

### 3.7 Logging and journaling

- Hot-path `printf`: none; the OMS prints only anomalies. The risk decision log is an in-memory ring of
  fixed records (Phase 4), written as CSV after the day.
- The order journal (`--journal DIR`, Phase 3) is the one log on the trading path: one record per order event,
  written *before* the action (write-ahead). Measured: book tick-to-trade p50 982 → 2,344 ns with the journal
  on, the send stage 260 → 1,543 ns (5 runs, medians). Optimized in §4.1.

### 3.8 Throughput and memory as the workload grows

In one process (`/usr/bin/time`, `--repeat` 1 / 10 / 100): touch 131 k / 656 k / 1.54 M ticks/s, book 66 k /
328 k / 445 k ticks/s; start-up (CSV parse, planning) dominates the small runs. Max RSS 22 → 29 → 106 MB (book):
results and latency samples are kept for the whole run, ~0.3 KB per tick; the per-tick path does not grow.

Two processes, exchange rate 2,000 → 200,000 ticks/s (2 runs each): no packet lost on loopback at any rate;
tick-to-trade p50 ~55 µs at 2,000, ~35 µs at 10,000 (lower; not investigated), 44 µs to 530 µs at 50,000, 90–530 µs at 200,000: above ~50,000 ticks/s the receiver falls behind and queueing in
the socket buffer shows up as latency. Orders filled on a later tick than decided rise from 2–4 to 790–860 of
~860 (the exchange moves on before the order arrives).

## 4. Optimizations kept

### 4.1 Order journal: one copy into a shared file mapping instead of one `write()` per record

- **Bottleneck**: with `--journal`, the journal's `write()` per record was ~1.3 µs of the book tick-to-trade
  (§3.7). `bench_recovery`: 1.0–1.07 µs p50, 3.6–3.9 µs p99 per record, fsync off.
- **Hypothesis**: the cost is the system call. A `MAP_SHARED` file mapping is the page cache itself, so copying
  the record into it gives exactly the durability `write()` gave under the default policy (the record survives
  the process dying, not a power loss), with no kernel entry.
- **Change** (`src/journal.cpp`): the file is grown with `posix_fallocate` (1 MiB, doubling) and mapped; every
  new page is touched at growth time so steady-state copies take no page fault; `append` copies length, type,
  payload and CRC (CRC last) and advances; the destructor cuts the file to its records. Policy Always uses
  `msync(MS_SYNC)` on the record's pages. A file left by a crashed writer ends in zeros: replay and reopen do
  not count them as torn. File format unchanged.
- **Measured**: `bench_recovery`, fsync off, 3 runs: p50 1,002–1,072 → 191–221 ns, p99 3,607–3,948 → 210–241 ns.
  End to end (book, 5 runs, medians): tick-to-trade p50 2,344 → 972 ns and p99 11,212 → 4,058 ns with the journal
  on; the send stage 1,543 → 310 ns. fsync on: 2.5–2.7 ms → 1.1–1.2 ms p50 (msync of one page instead of
  fdatasync of the file; a virtual disk, so treat as indicative).
- **Trade-offs**: the max rose to ~9 ms in the benchmark, which appends 10 MB and so grows the file four times
  (growth preallocates and touches the new chunk inside `append`). A day's journal is ~15 KB, far below the first
  1 MiB, so a run never grows. A growth thread or a larger first chunk would take it off the path. While open the
  file is 1 MiB long; `posix_fallocate` makes a full disk an error at growth instead of a `SIGBUS` on a copy.
  Linux-specific (`mremap`). Mapping a file on `/mnt/c` (9p) works but is slow; keep journals on a Linux file system.
- **Tests** (`test_journal`): a forked child appends and calls `_exit` without destructors; the parent replays all
  five records, torn 0, reopens, appends and finds six. A 40,000-record journal grows past the first chunk and
  replays in order. The torn-tail and restart tests pass unchanged except one equality: a tear that ends in zero
  bytes now reports a few bytes less torn (documented in the test). During development the same tests caught my
  first version zeroing a byte of every page *of existing records* on reopen.

### 4.2 Options: spin instead of sleeping (`--pace-wait spin`, `--rx-wait spin`)

- **Bottleneck**: sleeping between ticks costs 2–5× on every stage after the wake-up (§3.4).
- **Change**: `wait_until_ns(t, spin)` spins the whole gap; `MdReceiver::set_busy_poll` makes the receive loop call
  `poll()` with a zero timeout once data flows. Defaults unchanged.
- **Measured**: §3.4: paced tick-to-trade p50 11.1 → 5.9 µs, two processes 52.5 → 26.1 µs.
- **Trade-offs**: a core at 67–98%. `--rx-wait spin` still makes a system call per pass: kernel sockets cannot be
  read without one, which is what kernel bypass removes (§6).

## 5. Tried and rejected (measured, then reverted)

| change | why it looked promising | measured | decision |
|---|---|---|---|
| Reuse emptied price levels during the synthetic refresh (an `OrderBook` batch that keeps a level emptied by a cancel until the batch ends, so the re-add finds it) | removes the map erase + insert per level per tick; `bench_hotpath` refresh 642 → 390 ns (−39%) | on the *recorded* ticks the refresh got slower (p50 601–732 → 672–802 ns, 3 runs each); paired vs HEAD: tick-to-trade p50 −90 ns but p99 +290 ns (6 of 8 pairs worse); throughput −5% (5 of 6 pairs); branch misses 2.1–2.7× | reverted; patch in `results/phase9/rejected_level_reuse.patch` |
| `match_limit(Side, Price)` overload instead of `std::optional<Price>` by value | 73% of `submit_synthetic` samples on one instruction after the argument set-up (a store-forwarding stall?) | refresh 360–396 vs 394 ns | reverted (the samples were skid) |
| `recvmmsg()` batches for the UDP lines | half of all receive calls returned EAGAIN | md receive → pipeline p50 5.3–6.1 → 6.1–6.2 µs | reverted |

The level-reuse attempt is the lesson of this phase. The micro-benchmark's price stream moved 0 or ±1 tick, so
consecutive synthetic books shared most of their levels; the recorded one-minute closes move a median 8 ticks
(10% do not move), so with 5 levels a side they rarely share any. On real data reuse rarely hit, and the
held levels added work and data-dependent branches (2× branch misses in `submit_synthetic`, `add`, `match` and
`cancel`). `bench_hotpath` now runs the refresh on both streams.

## 6. Correctness builds

- **AddressSanitizer + UndefinedBehaviorSanitizer** (new: `-DOMS_ASAN=ON`, `tools/asan_tests.sh`; every CTest
  suite, the real-data programs single- and multithreaded, journal and risk log, the sharded desk with loss, and
  a two-process UDP + TCP run with drops). It found references bound to fields of the packed `Tick`
  (`#pragma pack(1)`, wire format): `std::max(end_seq_, p.tick.seq)` in `MdSequencer::on_packet`,
  `std::max(s.state.last_seq, t.seq)` in `MultiFeedHandler::on_tick`, and `push_back(t.seq)` in `test_md_feed`
  and `test_udp`; a search for the same pattern found one more, `std::max<Price>(t.last, 0)` in the impact
  model. A `const uint64_t&` to a field at an odd offset is misaligned: `types.h` already forbids it, x86
  tolerates it, and it is still undefined behaviour the compiler may exploit. Fixed by copying the field first
  (`SeqNum{t.seq}`). UBSan stops at the first report in each process, so this took two rounds; the final run:
  29/29 suites and 8 program runs, no reports.
- **ThreadSanitizer** (`tools/tsan_tests.sh`, Phase 5/6) on the final tree: 33 runs, no reports.
- Neither is used for any timing: sanitizer builds are 2–10× slower and change memory layout.

### The final tree against the Phase 8 commit

`tools/paired_latency.sh 8 results/phase9/paired` (RelWithDebInfo, `--latency`, file feed, no journal, so none
of the kept changes is on this path), medians of 8 alternating pairs, ns:

| fill model | t2t p50 HEAD → tree | per pair | t2t p99 HEAD → tree | risk p50 |
|---|---:|---|---:|---:|
| touch | 381 → 380 | 5 of 8 lower, −111 to +81 | 927 → 802 | 120 → 111 |
| book | 1,368 → 1,332 | 8 of 8 lower, −11 to −61 | 2,881 → 2,971 | 120 → 120 |

Instruction counts are identical (`--repeat 40`, book: 1,291,140 k HEAD vs 1,291,137 k tree), so the book p50
shift is code layout, not an optimization, and is not claimed. The machine was throttled during this run (both
builds ~1.3 GHz by cycles / task-clock, against ~1.8 GHz earlier), which is why the absolutes are above §2's; the
pairing cancels it. `bench_book` (Release, 3 alternating runs each): `OrderBook::cancel` 196–211 → 225–257 ns/op
although the order book source is identical to HEAD's (layout or noise; not investigated further), engine
`add_order` 1,032–1,817 → 1,076–1,391, the rest within the run-to-run spread.

## 7. Limits of these measurements, and future work

- WSL2: no isolated cores, the hypervisor schedules host work on the same physical cores, and VM exits flush
  caches; no kernel-side perf samples (paranoid 2); timer and power states are the host's. Absolute numbers
  move ±10–20% between sessions; only paired comparisons are trusted.
- No NIC: all networking is loopback, where "the network" is a memcpy inside the kernel. Nagle, interrupt
  coalescing, NIC queues and busy-poll sockets (`SO_BUSY_POLL`) cannot be studied meaningfully here.
- **Kernel bypass (DPDK, Solarflare/AMD Onload, ef_vi, AF_XDP)**: not attempted. It needs a supported NIC and
  hugepages on bare metal, neither available in WSL2. It is the next step for the 8–30 µs order send and the
  receive path: the application polls the NIC queue in user space, so there is no system call, no wake-up and
  no copy through the socket layer.
- Further candidates, with evidence: the synthetic refresh (~600 ns of the book tick-to-trade; red-black tree
  erase/insert and pmr pool ~13% of book cycles) would be cheapest as a small flat array of levels per side; a
  growth thread for the journal; the byte-wise CRC (most of the remaining ~200 ns per journal record, by
  subtraction; not separately measured).
