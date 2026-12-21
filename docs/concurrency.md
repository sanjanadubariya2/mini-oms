# Concurrency

How mini_oms uses threads, and why the default is still one. Design detail:
[architecture.md §16](architecture.md#16-multithreaded-mode-upgrade-phase-5---threads-mt) (the five-thread pipeline)
and §17 (the sharded desk). Measurements: `results/analysis.md` (Phases 5, 6, 9).

## 1. Three execution models

| model | where | threads | what it is for |
|---|---|---|---|
| single-threaded (default) | `mini_oms`, `exchange`, `desk` | 1 | the baseline: lowest latency on this machine, exactly reproducible |
| five-stage pipeline | `mini_oms --threads mt` (TWAP/VWAP) | md receive → feed → strategy → risk+OMS ⇄ gateway | to measure what threads cost and buy |
| sharded desk | `desk --threads mt --shards K` | K shard threads + 1 risk thread | throughput across many instruments |

**Ownership rule, everywhere:** every piece of mutable state has exactly one owning thread. Threads exchange
messages by value through bounded single-producer single-consumer rings. Risk and OMS state have **one writer**
(the OMS thread, or the desk's risk thread). Nothing is shared and locked on the hot path.

## 2. The SPSC ring (`spsc_ring.h`)

```
 producer:  write slot[tail & mask] ; tail.store(tail + 1, release)
 consumer:  t = tail.load(acquire) ; if head != t: read slot[head & mask] ; head.store(head + 1, release)
```

- Power-of-two capacity, allocated once. 64-bit `head` and `tail` that only grow. Empty: head == tail. Full:
  tail − head == capacity (no wasted slot). Wraparound is tested with indices started near 2^64.
- **Acquire/release pairing:** the release store of `tail` publishes the slot contents. The consumer's acquire load
  of `tail` makes them visible. The same pair on `head` stops the producer overwriting a slot still being read. No
  seq_cst is needed on the data path.
- **Cached opposite index:** each side keeps its last view of the other's index and re-reads it only when the
  cached value says full or empty, so most operations touch no shared cache line.
- **Cache-line separation:** producer fields, consumer fields and read-only fields sit on separate 64-byte lines.
  Measured (`bench_spsc`): with both sides' fields on one line (false sharing), throughput falls to 0.37–0.51×.
- `T` must be trivially copyable. Push and pop are **wait-free** (a bounded number of steps whatever the other thread
  does). Full and empty are reported, not waited on. The caller's wait policy decides what to do.

Why every ring is genuinely SPSC: each has one producer thread and one consumer thread, fixed at construction. Where
the topology is not SPSC, it is not forced into a ring:

- **OMS → strategy feedback is a SeqLock**, not a ring. A ring back would close a cycle (strategy → oms → strategy),
  and with both full each thread would wait for the other forever. The writer never waits; a reader retries only
  while a write is in progress. The view carries how many intents the OMS has processed, so the strategy never sends
  the same child twice.
- **The OMS ⇄ gateway cycle** is broken on the OMS side: while the command ring is full, the OMS keeps draining the
  report ring into a per-slot inbox, so the gateway thread can always make progress.

## 3. Waiting, backpressure, shutdown

| `--wait` | idle consumer | cost |
|---|---|---|
| spin | `PAUSE` | a core per thread, always |
| yield (default) | `sched_yield()` | a core per thread when others want it |
| block | `poll()` on an eventfd doorbell | ~30 µs wake-up per hand-off on this VM |

**Lost wake-up protocol (`Doorbell`):** the consumer sets `sleeping`, issues a seq_cst fence, re-checks the ring, and
only then sleeps. The producer pushes, issues a seq_cst fence, and rings if `sleeping` is set. Without the two fences,
store-load reordering lets each side miss the other's write. This is the one place seq_cst is required. 20,000
sleep/wake cycles are tested without relying on the 100 ms safety timeout.

**Backpressure, never loss:** every full ring makes its producer wait. Order intents and execution reports are never
discarded. A UDP drop by the kernel shows as a sequence gap and goes through A/B arbitration and recovery.

**Startup and shutdown:** rings, sockets and recorders are created before any thread starts. Shutdown is in-band: a
Stop message follows the data through every ring, so queues drain in order. An exception on any thread sets an abort
flag and rings every doorbell. Every wait then throws, all threads are joined, and the first error is rethrown. C++17
has no `std::jthread`, so a `std::atomic<bool>` is the cooperative stop. Optional pinning: `--cpus` / `--pin`.

## 4. Determinism

| mode | results |
|---|---|
| `--threads mt --lockstep` | identical to single-threaded, all output files. The feed waits until the OMS has finished each tick (a Marker per tick through the gateway ring, answered by MarkerAck) |
| `--threads mt`, free-running | identical when consumers keep up; otherwise orders pile up in flight, and the open-order limit can refuse some |
| `desk --lockstep` | identical to single-threaded when no account-level limit binds |
| any mode | invariants hold (checked at every day end) |

## 5. Race conditions found and fixed while building it

- Lockstep stalled under `yield`: the day-end settle consumed the MarkerAck inside the pipeline, and the OMS loop
  looked for it only after its own pump found work. Fixed by checking on every pass.
- Two-process multithreaded runs lost the first ~666 ticks: sockets were bound only after ~120 MB of latency
  recorders were zeroed, so the first packets went to an unbound port. Fixed by binding first. The cause is
  inferred: those packets count as NoPorts, which the script did not read.
- A data race and a race condition are different: the naive atomic risk check has **no data race** (every access
  is atomic) and ThreadSanitizer stays silent, yet the logic over-approves. TSan proves the absence of one kind of
  bug only.

## 6. Measured trade-offs (this machine: 4 vCPU WSL2 VM; nothing is isolated)

| measurement | single thread | five threads |
|---|---|---|
| paced replay tick-to-trade p50 | 2–17 µs | 136–240 µs (`block`) |
| UDP + TCP tick-to-trade p50 | 52 µs | 159 µs |
| unpaced throughput | ~195k ticks/s at 0.9 cores | ~400k ticks/s at 4.3 cores (`yield`) |
| paced at 2,000/s, Phase 9 (`/usr/bin/time`) | 10.6 µs p50, 9% CPU | spin 14.0 µs (p99 14.5 ms), yield 14.3 µs, block 128 µs |
| ring throughput (`bench_spsc`) | – | 45–73 M msg/s; false sharing 0.37–0.51×; mutex queue 0.08–0.15× |
| desk, 100 instruments | 771k packets/s | 1.28M (3 shards + risk) |
| desk tail latency at 20k packets/s | p99 351 µs | p99 6.2 ms (2 shards) |

**Conclusion:** on this machine, threads buy throughput and cost latency. Each hand-off costs a wake-up or a busy
core, and five or six spinning threads on four vCPUs get descheduled. That is a property of this VM, not a law. On
dedicated, isolated cores with busy polling the trade-off would be measured again, not assumed.

## 7. Verification

- `tools/tsan_tests.sh`: ThreadSanitizer build (`-DOMS_TSAN=ON`) of the ring, threaded and risk suites plus
  multithreaded program runs (33 runs, no reports in Phase 9; rerun in the final validation).
- `test_spsc_ring`: empty/full/capacity, wraparound near 2^64, concurrent order and integrity, saturation loses
  nothing, the SeqLock never tears, the doorbell loses no wake-up, stop wakes a sleeper, ping-pong for every policy.
- `test_threaded`: lockstep == single-threaded, saturated queues lose nothing, reports in order, errors propagate
  and every thread exits, repeated start/stop, and `settle_ignores_another_days_done_count` (B20, below).
- **B20, fixed in the final phase.** Free-running runs sometimes left a whole day's orders unanswered: 1 in 11 runs
  in Phase 9 on an idle machine, 259 of 600 with four stress copies on four vCPUs. Cause: an ABA problem. The day-end
  settle compared the gateway's per-slot done counter with the pipeline's sent count. The slot is reused every day
  and its counter was reset only when the gateway thread processed the next Open, so a lagging gateway thread could
  show yesterday's final count, equal to today's sent count on identical days. The settle then ended at once, and
  the day's reports arrived after its slot was closed (all counted late). Fix: the published count carries its
  generation (`done_word`). After the fix: 0 of 600 under the same load, and the deterministic test fails against
  the old comparison.
- Final validation (`results/final/concurrency/`): lockstep == single-threaded for both fill models; free-running
  spin / yield / block with 64-slot rings, and paced, all keep their invariants.
