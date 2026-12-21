# mini_oms interview guide

A guide for presenting mini_oms in a junior C++ developer interview: a pitch, a walkthrough, two traces through the
code, and 66 questions with answers taken from the implementation and its measurements. For the full per-phase
notes behind each answer, see [INTERVIEW.md](INTERVIEW.md). Topic docs:
[order_lifecycle](order_lifecycle.md), [network_protocol](network_protocol.md), [risk_management](risk_management.md),
[concurrency](concurrency.md), [execution_algorithms](execution_algorithms.md), [PERFORMANCE](PERFORMANCE.md).

**Ground rule for every answer:** say what is simulated. mini_oms is a local simulator. It replays a week of
historical NSE 1-minute bars for one stock, against an exchange program written in this repository. It has never
connected to a market, is not exchange-certified, and is not suitable for live trading. Saying that first makes
every number afterwards credible.

---

## 1. The 30-second pitch

> "mini_oms is a C++17 trading simulator I built to learn how institutional execution systems work end to end. An
> exchange process replays real RELIANCE minute bars over UDP on two redundant lines into a shared limit order
> book. A trading process arbitrates the lines, recovers lost packets over TCP, and runs five execution algorithms:
> TWAP, VWAP, POV, iceberg and passive. Every order goes through an atomic check-and-reserve risk engine, then over
> a binary TCP protocol with sessions, replay and deduplication, into an OMS with a full lifecycle state machine.
> I measured it with perf, sanitizers and paired benchmarks: the trading logic is tens of nanoseconds per stage, and
> the microseconds are all syscalls and wake-ups. I also wrote failure-injection tests where the exchange's own
> counts must reconcile exactly with the OMS rebuilt from its journal."

## 2. The two-minute architecture walkthrough

Draw this:

```
            ┌──────────────── exchange process ────────────────────────────────┐
            │ CSV replay ─► UDP publisher (lines A + B, optional loss)          │
            │      │        MdRecoveryServer (retransmit / snapshot, TCP)       │
            │      └─────► MatchingEngine: ONE shared price-time book           │
            │              + synthetic depth;  OrderServer (TCP sessions)       │
            └────┬───────────────────────────▲──────────────────┬──────────────┘
          UDP A/B│              Retransmit /  │ NewOrder/Cancel/ │ ACK/FILL/
                 ▼              Snapshot      │ Replace/Status   ▼ CANCELLED/REJECT
            ┌────┴───────────── mini_oms process ─────────────────┴──────────────┐
            │ [1] Feed: A/B arbiter → recovery → FeedHandler (MarketState)       │
            │ [2] Strategy: TWAP / VWAP / POV / iceberg / passive → OrderIntent  │
            │ [3] Risk: check_and_reserve (11 limits + reservation, one call)    │
            │ [4] Execution: OMS assigns the id, journal, gateway.send_order     │
            │ [5] OMS: lifecycle state machine, position, exact P&L ◄── reports  │
            │     Journal (append-only, CRC, mapped) ── replay rebuilds the OMS  │
            └────────────────────────────────────────────────────────────────────┘
```

Talking points, in this order:

1. **Data:** real one-minute bars, one tick per bar. Bid/ask is a modelled spread around the close. The book depth
   is **synthetic**, because minute bars have no order book.
2. **Market data:** fixed 48-byte packets on two UDP lines (unicast or multicast). The arbiter delivers each seq
   once, in order. If both lines lose a tick, it is fetched over TCP; failing that, a snapshot; failing that, the
   feed is marked stale and nothing trades.
3. **The five boxes** run in one thread per tick. Integer prices (paise) everywhere, and zero heap allocations on
   the hot path (a test replaces `operator new` with a counter).
4. **Risk before send:** the reservation exists before the order leaves, so working orders count against every
   limit, and over-execution is impossible in five independent layers.
5. **Orders over TCP:** a binary protocol with a session layer (logon with a resume point, heartbeats, replay by
   exec id, dedup by client order id, status queries). It never blindly resends.
6. **Proof:** 29 C++ test suites in three build types, ASan/UBSan and TSan builds, deterministic replay checked by
   checksums, and two-process failure injection reconciled across processes.
7. **Performance:** perf and strace showed the code is not the bottleneck; syscalls and sleeping are. The mapped
   journal took 0.8 µs off every journalled event. Optimizations that won micro-benchmarks but lost end to end
   were reverted.

## 3. Complete tick-to-trade trace (two processes, book model)

| # | where | what happens | cost on this machine |
|---|---|---|---|
| 1 | `exchange_main.cpp` loop | at the tick's scheduled time: `MdPublisher::publish` sends a 48-byte datagram on line A and line B (seeded loss) | sendto syscalls |
| 2 | same | `OrderServer::on_tick` → `MatchingEngine::on_tick`: once per seq, expire DAY orders on a new date, replace last tick's synthetic depth (each synthetic order matches first, then rests) | ~400–700 ns (the book refresh) |
| 3 | `MdReceiver::run` | `poll()` wakes on the socket; `rx_ns = mono_ns()` (vDSO `CLOCK_MONOTONIC`); `recvfrom` each line; validate size, magic, version | wake-up from sleep: tens of µs; spin mode: much less |
| 4 | `FeedArbiter::on_packet` | in-order release by seq; hold early ticks in a `std::map`; drop duplicates; a hole waits 10 ms for the other line, then `FeedRecovery` | 5–7 ns per packet |
| 5 | `AlgoSession::on_tick` | new IST date → close yesterday's pipelines (day-end invariant check), start today's; pick which pipeline goes first by a hash of seq (shared book: first takes the best price) | – |
| 6 | `Pipeline::on_tick` | `gateway_->on_market_tick`, then `deliver_reports()`: apply any reports already read | – |
| 7 | `FeedHandler::on_tick` | seq gap / stale check, price sanity (`bid > 0`, `ask ≥ bid`, `last > 0`), update `MarketState` (running VWAP) | ~5 ns |
| 8 | `OMS::view` + `Strategy::on_market` | position view (filled, reserved); the strategy returns `std::optional<OrderIntent>`: target − (filled + working), capped | ~8 ns (TWAP) |
| 9 | `RiskEngine::check_and_reserve` | 11 checks in order, overflow-checked; on pass the reservation is written and an id returned; decision logged into a ring | ~50–100 ns |
| 10 | `Execution::send` | `OMS::on_new_order` assigns id n+1 (PENDING_NEW), journal record (memcpy into the mapping), `TcpOrderGateway::send_order` encodes a 31-byte `NewOrderMsg` → `BufferedConn` → `send()` with `TCP_NODELAY` | encode ~25 ns; send 8–30 µs (kernel) |
| — | **tick-to-trade** ends here | from `rx_ns` to `send()` returned | **p50 54–70 µs at 2,000 ticks/s (Release, 5 runs); `--rx-wait spin` 41–80 µs** |
| 11 | exchange `OrderServer::handle_readable` | `StreamDecoder` reassembles; session checks the cl_ord_id is new; `MatchingEngine::add_order`: validate, match against the opposite side's FIFO at the maker's price, rest or cancel the remainder | ~1 µs |
| 12 | same | ACK and FILL reports appended to the session's log, then sent | send syscalls |
| 13 | mini_oms `PollHook` | the order socket shares the receiver's `poll()`; `TcpOrderGateway::poll_reports` decodes 86-byte `ExecReportMsg`s | |
| 14 | `OMS::on_exec_report` | duplicate filter by exec id; legal transition check; cum qty / notional; `RiskEngine::sync` applies the difference | ~70 ns for order+ACK+2 fills |

The in-process path (`--feed file`) is steps 5–10 with `BookGateway` calling the engine directly: tick-to-trade is
a few hundred ns, most of it the synthetic book refresh.

## 4. One order's life, told as a story

1. **Decision.** At 10:05 TWAP's cumulative target is 760 shares; filled 700, working 0, so it wants 60. Risk checks
   60 shares: child size, collar against the last trade, notional, the parent (700 + 0 + 60 ≤ 5,000), worst-case
   long (700 + 0 + 60 ≤ 5,000), gross, open orders, rate. It passes, and **60 shares are reserved now**.
2. **Send.** The OMS creates order 12 in PENDING_NEW, the journal records it, and the gateway sends `NewOrder{12,
   BUY, MARKET, 60}`.
3. **Exchange.** The book has 40 shares at 1,300.05 and 120 at 1,300.10. Two FILLs (40 @ 1,300.05, then 20 @
   1,300.10) follow the ACK, with exec ids 731, 732, 733.
4. **OMS.** ACK → WORKING. FILL 40 → PARTIALLY_FILLED (cum 40, leaves 20, reserved 20). FILL 20 → FILLED, reserved 0.
   Average price 1,300.0833 is displayed rounded; cum notional is exact in paise. Risk `sync` moves 60 from
   reserved to position.
5. **What could go wrong, and what happens:**
   - The connection drops after the exchange filled it but before the FILL arrived: order 12 → UNCERTAIN, 60 stay
     reserved, no new orders. On reconnect, logon with last exec id 731 makes the exchange replay 732 and 733 before
     `LogonAck`. Order 12 is FILLED, nothing is uncertain, and trading resumes. No resend, no double count.
   - The same FILL is delivered twice: the second has an exec id that is not newer, so it is dropped and counted.
   - A cancel was in flight when the fill came: the order stays PENDING_CANCEL with fewer leaves, and the
     exchange's CANCEL_REJECT (TooLateToCancel) changes nothing.
   - The exchange restarted (new instance id): the session is unknown, reconciliation cannot vouch for anything,
     and the pipeline goes to **Failed**. A human decides.

---

## 5. Questions and answers

Levels: ★ basic, ★★ intermediate, ★★★ deep. Each answer points at the code or a measurement.

### A. C++ language and STL

**1. ★ Why integers for prices instead of `double`?**
Prices are `int64` paise. The CSV parser converts "1412.30" to 141230 without going through `double`
(`csv_loader.cpp`). Binary floating point cannot represent 0.1 exactly, so sums of fills would drift and two
reconciliations could disagree by a paisa. With integers, cum notional is exact and every Python cross-check
matches the C++ to the paisa. Averages are computed for display only, rounded half up.

**2. ★ How do you guard integer overflow?**
`checked.h` wraps `__builtin_mul_overflow` and `__builtin_add_overflow`. Risk refuses an order whose exposure would
overflow (reason `Overflow`) instead of wrapping (`test_overflow_is_refused_not_wrapped`). Signed overflow is
undefined behaviour in C++, so "it wraps" is not even a safe assumption.

**3. ★ What is `std::optional<OrderIntent>` buying you over a pointer or a flag?**
A strategy returns either nothing or a value, with no heap allocation and no ownership question. The type says
"maybe", so a caller cannot forget the check the way it can forget a sentinel value.

**4. ★★ Why `#pragma pack(1)` on wire structs, and what is the trap?**
Packing gives a fixed byte layout (a `Tick` is 44 bytes, an `ExecReportMsg` 86), so encode and decode are a
`memcpy` of a trivially copyable struct. The trap: packed members can be misaligned, and binding a reference to one
(`std::max(t.seq, x)` takes `const T&`, `push_back(t.seq)` too) is undefined behaviour. x86 tolerates it, so tests
passed, but UBSan in Phase 9 flagged five such places. The fix is to copy the value first:
`const SeqNum seq = t.seq;`.

**5. ★★ How do you check that a struct is safe to `memcpy`?**
`static_assert(std::is_trivially_copyable_v<T>)` and `static_assert(sizeof(T) == N)` next to each wire struct. The
SPSC ring also requires trivially copyable `T`, because nothing is ever destroyed in the ring.

**6. ★★ Why `std::map` for price levels and not `std::unordered_map`?**
Matching walks levels in price order from the best one. `std::map` gives the best price at `begin()` in O(1), insert
in O(log L), and stable nodes, so a `Level*` stored in an order stays valid while other levels come and go.
`unordered_map` has no order, so it would need a separate heap for the best price. A flat price ladder is faster
but needs a fixed price band, and prices drifted about 5% over the week. L is small (about 10 synthetic levels plus
participants). The levels use a `pmr` pool so nodes come from a preallocated arena.

**7. ★★ How is FIFO within a price level implemented, and why not `std::list` or `std::deque`?**
An intrusive doubly linked list threaded through a `std::vector<Slot>`, with free slots reused. `deque` cannot erase
from the middle in O(1), which a cancel needs. `std::list` can, with a stored iterator, but allocates one node per
order. The intrusive list gives O(1) append, O(1) cancel and no per-order allocation.

**8. ★★ How do you look up an order by id without a hash map?**
Exchange order id = `(generation << 32) | (slot + 1)`. Lookup is an array index. A stale id whose slot was freed and
reused is detected because its generation differs. No hashing, no node per order. The OMS likewise keeps orders in a
`std::vector` indexed by `id − 1`.

**9. ★★ When do iterators and pointers into your containers get invalidated?**
`std::vector` reallocation invalidates everything, which is why the OMS and risk `reserve()` and pre-fault their
vectors at the start of each day (a reallocation on the hot path would be both an allocation and a latency spike).
`std::map` nodes never move, so `Level*` survives other inserts and erases, but not the erase of its own level.
`unordered_map` rehashing invalidates iterators but not element addresses. The rules are documented at the top of
`order_book.h`.

**10. ★★ Where do you use virtual functions, and what do they cost?**
`Strategy` and `OrderGateway` are interfaces. One indirect call per tick is a few ns against hundreds of ns of other
work (`bench_hotpath`: TWAP's `on_market` ~8 ns in total). In return, the five strategies and four gateways
(in-process touch, book, TCP, threaded queue) are swapped without touching the pipeline. Phase 9's `-fno-inline`
build showed inlining matters far more than virtual dispatch: it tripled the book refresh time.

**11. ★★ How is RAII used?**
Sockets (`TcpSocket`, `UdpSocket`) close in their destructors. The journal unmaps and truncates the file to its
written length in its destructor. Threads are joined by `StageThread`'s owner before rethrowing the first error.
Nothing is closed by hand on an error path, so an exception from any stage cannot leak a descriptor.

**12. ★★ Why no exceptions on the hot path, but exceptions elsewhere?**
Framing errors in `StreamDecoder` throw, because the stream is untrusted after one: the connection is dropped.
Configuration errors throw. Normal outcomes (a risk refusal, an anomalous report) are return values and counters,
because they are expected and cheap paths matter. A thrown exception costs microseconds.

**13. ★★★ What does `noexcept` and move semantics matter for here?**
Messages are trivially copyable values copied through rings, so moves are copies. Where containers hold movable
types (`std::vector<std::unique_ptr<Strategy>>`), a `noexcept` move constructor lets `vector` move instead of copy on
reallocation. Ownership transfer is explicit: `plan_run` returns a `unique_ptr<Strategy>`, and the pipeline owns it.

**14. ★★★ What C++17 limits did you hit?**
No `std::jthread` or `stop_token` (C++20), so a `std::atomic<bool>` stop flag plus doorbells. No
`std::atomic_ref`, so the SeqLock stores its payload as atomic words. `std::hardware_destructive_interference_size`
is not reliable across compilers, so 64-byte alignment is explicit. No designated initialisers, so configuration
structs use default member initialisers.

### B. Memory and performance

**15. ★ How do you know the hot path makes zero allocations?**
`test_hot_path` replaces global `operator new` with a counting version, warms up, then runs 6,000 ticks and 4,000+
TWAP orders, and asserts the count did not move. That forced design choices: orders in a `vector` indexed by id,
containers reserved per day, the risk log as a preallocated ring, latency recorders preallocated, and no
`std::string` built per tick.

**16. ★★ What is pre-faulting and why did it matter?**
`reserve()` gets virtual memory, but the first write to each page still faults (~2 µs on this VM). In Phase 1 the
in-process p99 tick-to-trade was 921 ns, set by 8 deterministic page faults per replay. `prefault()` writes once per
page up front, and the p99 dropped to 271 ns.

**17. ★★ How did you measure latency without distorting it?**
`mono_ns()` (`steady_clock`, vDSO, ~20–30 ns) at stage boundaries into preallocated per-stage buffers. Percentiles
are computed after the run. Recording is off unless `--latency` (no clock reads otherwise). The clock cost is inside
every interval and documented, so a 30 ns stage is at the resolution limit, not "30 ns of work".

**18. ★★ What did profiling show was the bottleneck?**
perf (hardware counters, `:u` events in WSL2) and strace: the code stages take tens of ns (codec ~25, strategy ~8,
OMS update ~70). In book mode most of the in-process tick-to-trade is the exchange's synthetic depth refresh (about
600 ns), which runs on the same thread. In two-process mode the microseconds are syscalls (8–30 µs per TCP send) and
waking from `poll()`/sleep, which makes every stage after it 2–5× slower through cold caches.

**19. ★★★ Tell me about an optimization you rejected.**
Reusing order book levels across the per-tick refresh: 39% faster in the micro-benchmark, but slower on the real
data (p99 +290 ns paired, −5% throughput, 2–2.7× more branch misses). The benchmark's prices moved 0 or ±1 tick per
step; real minute closes move a median 8 ticks, so reuse rarely applied and its bookkeeping became pure overhead.
The lesson: a micro-benchmark is only as good as its input distribution. The patch is kept, unapplied.

**20. ★★★ Tell me about an optimization you kept.**
The journal. Each record was a `write()` syscall, ~1.0 µs p50. It is now a `memcpy` into a `MAP_SHARED` mapping of
the file: p50 ~0.2 µs, and with `--journal` book tick-to-trade p50 2,344 → 972 ns. The durability is identical: a
shared mapping is the page cache, so a crash after the copy loses nothing, exactly like after `write()`. Neither
survives a power cut without `msync`/`fsync` (~1 ms here). Growth uses `posix_fallocate` + `mremap` and pre-faults
new pages. A test forks a child that `_exit`s mid-run and replays all its records.

**21. ★★ Do compiler flags matter?**
Measured 7 builds: -O0 is 5–10× slower. Above -O1, end-to-end differences were within noise (-O2, -O3,
`-march=native`, LTO), and all produced identical fills. `-fno-inline` tripled the book refresh. LTO shrank the
binary to 559 KB from 677 KB at -O3 (`-fno-inline`: 1.38 MB). I kept the default and documented the evidence instead of chasing a flag.

**22. ★★ Cache-line alignment and false sharing: did you measure it?**
Yes, `bench_spsc`: the ring with producer and consumer fields on separate 64-byte lines does 45–73 M msg/s. With
them packed on one line, every push and pop invalidates the other core's copy, and throughput drops to 0.37–0.51×.

### C. Concurrency

**23. ★ Why is the default single-threaded?**
Because it measured fastest here. Paced tick-to-trade p50 2–17 µs single-threaded vs 136–240 µs with five blocking
threads; each hand-off costs a ~30 µs wake-up, and spinning threads on 4 vCPUs get descheduled. Multithreading
doubled unpaced throughput (~400k vs ~195k ticks/s) at 4.3 cores instead of 0.9. It is a trade-off to measure,
not a default to assume.

**24. ★★ Explain acquire and release in your ring.**
The producer writes the slot, then `tail.store(release)`. The consumer `tail.load(acquire)`, then reads the slot.
Release makes every earlier write visible to a thread that acquires the same variable and sees the new value, so the
consumer can never read a half-written slot. The mirror pair on `head` stops the producer reusing a slot still being
read. Relaxed would allow reordering. seq_cst would add a full fence for nothing here.

**25. ★★★ Where did you need seq_cst, and why?**
The doorbell's sleep protocol: the consumer sets `sleeping`, then re-checks the ring; the producer pushes, then
checks `sleeping`. That is a store followed by a load of a *different* variable on each side. Acquire/release does
not order a store before a later load (store-load reordering), so both could miss each other and the consumer would
sleep on a non-empty ring. A seq_cst fence on both sides forbids it. Tested with 20,000 sleep/wake cycles that must
not rely on the 100 ms timeout.

**26. ★★ Lock-free vs wait-free: which is your ring?**
Wait-free: push and pop finish in a bounded number of steps whatever the other thread does. There are no CAS loops,
because each index has one writer. Lock-free only guarantees that *some* thread makes progress, and a CAS loop can
starve one thread.

**27. ★★ Why not a queue in both directions between strategy and OMS?**
It would form a cycle: strategy → OMS → strategy. With both rings full, each thread waits for the other forever.
The OMS publishes its position view through a SeqLock instead (the writer never waits; a reader retries only
during a write), and the view counts intents processed, so the strategy adds the ones still in flight and never
double-sends.

**28. ★★★ Why are atomics not enough for the risk check?**
One decision reads about eight values (position, working buys and sells, their notionals, parent totals, open
count, the rate window) and writes about six. Each atomic is consistent alone, not with the others. Two threads can
both read "room for 300", both pass, and both add, so the total ends over the limit. A CAS fixes one counter but not
two limits at once. `test_atomics_alone_are_not_enough` replays that interleaving deterministically, and `bench_risk`
showed 9,967 over-limit approvals in one Phase 4 run and 0 in another, and 16,684 and 27,284 in the two final
validation runs. The fix is a mutex (`ConcurrentRiskEngine`) or, the
usual low-latency choice, a single owning thread fed by queues (the desk's risk thread).

**29. ★★ Data race vs race condition?**
A data race is unsynchronised concurrent access with at least one write: undefined behaviour, and what TSan detects.
A race condition is a logic error in the ordering of correctly synchronised operations. The atomic risk check has the
second and not the first, so TSan stays silent while it over-approves. A clean TSan run proves less than it seems.

**30. ★★ How do threads stop cleanly?**
In-band: a Stop message follows the last data through every ring, so queues drain in order. On an error, the first
exception is kept, an abort flag is set and every doorbell rung; every wait checks the flag and throws, all threads
are joined, and the original exception is rethrown to the caller.

**31. ★★ How do you shard many instruments without breaking account limits?**
Instrument `i` lives on shard `(i − 1) % K` with its book, feed state, parents and OMSs. Account risk stays central:
one risk thread owns `AccountRisk`, and shards send `Check` and `Sync` requests over their own SPSC rings, served
round robin. Decisions across instruments are serialised against one running account total, so they cannot
collectively exceed it. One request in flight per parent prevents a parent racing ahead while waiting.

**32. ★★★ How is the threaded mode deterministic?**
`--lockstep`: the feed waits until the OMS has processed each tick and every report it caused (a Marker per tick
down the gateway ring, answered by MarkerAck). All output files are then identical to single-threaded, which the
final validation checks for both fill models. Free-running mode is not guaranteed identical, and is documented as
such; the invariants hold in every mode.

**32b. ★★★ Tell me about a concurrency bug you found.**
B20, an ABA problem. At day end the OMS thread waits for the gateway thread to finish the day's orders, and it
treated "the gateway has done as many commands for this slot as I sent" as "nothing more can come". The slot is
reused every day and its done counter was reset only when the gateway processed the next day's Open. Under load the
gateway thread lagged by a day, and yesterday's final count equalled today's sent count (identical synthetic days).
The OMS closed the day at once, and its 33 reports arrived later and were dropped as late. The run was not silently
wrong: 33 orders were reported unanswered. It was invisible on an idle machine (0 of 300 runs) and frequent with four
stress copies on four vCPUs (259 of 600). Instrumenting the late-event counter showed every dropped event was a
report for a slot already closed with the right generation. The fix publishes the count together with its
generation, so another day's count can never compare equal. Under the same load: 0 of 600. A deterministic test
sets a stale count by hand and fails against the old comparison. Lesson: a counter reused across lifetimes needs an
epoch, and a race test that passes on an idle machine proves little.

### D. Networking and Linux

**33. ★ Why UDP for market data and TCP for orders?**
Market data is one-to-many, and stale data is worthless, so retransmitting everything in order (TCP's model) would
delay all ticks behind one loss. UDP plus sequence numbers, a redundant B line and on-demand recovery gives
freshness with completeness when needed. Orders need reliability and order per session, and a lost order must never
pass silently, so TCP, with an application session layer on top.

**34. ★ How does A/B arbitration work?**
Every tick is published on both lines. The arbiter releases each sequence number once, in order. An early tick (a
gap before it) is held in a `std::map` for up to 10 ms in case the other line has the missing one; copies are counted
as duplicates. With 5% random loss per line, one line alone loses ~140 of 2,625 ticks, and both together 3–8
(expected 2,625 × 0.05² ≈ 6.6).

**35. ★★ What does TCP guarantee and what doesn't it?**
In-order, lossless bytes *while one connection lasts*. Not whether the exchange processed an order whose connection
died after `send()` returned, not whether a report was read, nothing across two connections or a restart, and a hung
peer can stay "connected" for minutes. Hence session keys, replay by exec id, ClOrdID dedup, heartbeats (3 silent
intervals = dead), UNCERTAIN, STATUS and the journal.

**36. ★★ How do you turn a byte stream into messages?**
`StreamDecoder`: every message starts with a length. Bytes are appended to a reused buffer, and whole messages are
handed out. A read can hold half a message or several. An impossible length or unknown version throws and drops the
connection. Tested one byte at a time and with many messages per read.

**37. ★★ Partial writes, EINTR, EAGAIN: what happens?**
`BufferedConn` keeps a bounded output queue: a short write keeps the unsent tail, `EINTR` retries, and `EAGAIN` waits
for `POLLOUT`. A peer whose queue passes 4 MiB is dropped, so one slow client cannot stall the feed and every other
session. Tested through an injectable `IoOps` that returns each of those cases. `MSG_NOSIGNAL` turns a write to a
dead peer into `EPIPE` instead of a process-killing SIGPIPE.

**38. ★★ What is Nagle's algorithm and did `TCP_NODELAY` matter?**
Nagle holds small segments while an earlier one is unacknowledged, to batch them, which can add a delayed-ACK round
(tens of ms) to a 31-byte order. `TCP_NODELAY` is set on both ends. Measured in Phase 9 with an env switch: no
difference on loopback at this load (t2t 52 vs 57 µs, within noise), because each order was sent alone with nothing
unacknowledged. On a real network with bursts it would matter.

**39. ★★ poll vs epoll?**
The receiver watches 2–4 descriptors (two UDP lines, the recovery connection, the order sockets). `poll` is O(n) per
call but n is tiny, so `epoll` would add a syscall to register and gain nothing measurable. I documented that rather
than switch. `epoll` wins with hundreds of descriptors, like the exchange side of a real venue.

**40. ★★ Blocking vs busy polling?**
`--rx-wait spin` polls with a zero timeout, and `--pace-wait spin` busy-waits between paced ticks. In Phase 9 the
tick-to-trade p50 halved (UDP+TCP 52.5 → 26.1 µs; paced 11.1 → 5.9 µs): no wake-up, no cold caches, at the cost of a
core at 67–98%. The final Release re-measurement was less clear-cut: spin always cut the receive stage (p50 5.4–6.3 →
1.6–3.9 µs), but tick-to-trade was lower in 4 of 5 pairs and p99 worse in 2 of 5. With two processes spinning on 4
shared vCPUs, the spinner competes with the exchange. Both are options, off by default: the right answer depends on
whether you own the core, and it has to be measured on that core.

**41. ★★ What did strace show?**
For a two-process run, 12,877 `recvfrom` calls of which 6,753 returned EAGAIN. The receiver reads each line until
`EAGAIN` after every wake-up, so half the reads are empty. `recvmmsg` batching was tried and reverted: no
measurable end-to-end gain at one packet per tick per line.

**42. ★★★ What can't you measure on WSL2, and what would you do on real hardware?**
No isolated cores, a hypervisor between the code and the CPU, perf limited to user-space events, loopback only (so
no NIC, no interrupts, no real network). So the shape (code vs kernel) is trustworthy, the absolute numbers are not.
On bare metal: `isolcpus` + pinning, busy polling, `SO_BUSY_POLL`, then kernel bypass (Solarflare/Onload, DPDK,
AF_XDP), which need supported NICs. That is documented as future work, not attempted.

### E. Market microstructure and execution

**43. ★ What is the difference between TWAP and VWAP?**
TWAP splits the parent evenly over time buckets. VWAP weights buckets by the volume the market traded in them on
earlier days, aiming to match the day's volume-weighted price. VWAP needs a forecast; with ≤ 5 days of history here,
the profile copied one-off spikes (a block trade put 16.9% of a day's volume into one bucket) and tracked the real
volume curve *worse* than TWAP (gap 7.4 vs 5.1 pp).

**44. ★ What is implementation shortfall?**
The cost of execution against the decision (arrival) price, including the opportunity cost of what was not filled.
In the TCA, unfilled shares are charged at the window's last price. That is why iceberg, which "beat" VWAP by 21 bp on
the 61% it filled, is no better once the missing 39% is charged.

**45. ★★ How does POV avoid chasing its own fills?**
The target is external volume × r / (1 − r), counting only volume already printed. The replayed history does not
contain our fills, and with `--tape-includes-own 1` our own fills are subtracted from the tape, so participation
cannot feed on itself. Integer bps arithmetic is rounded down, so it never over-participates.

**46. ★★ What is a broker-side iceberg vs a native one?**
Native (NSE "disclosed quantity"): the exchange refreshes the visible part under one order id and keeps some queue
priority logic internally. Broker-side (mine): each slice is a new order, a new risk check and a round trip, and it
joins the back of the queue every time. The simulator's exchange has no native icebergs, and the docs say so.

**47. ★★ Why can't a passive order assume it fills when the price touches its level?**
There is an unknown queue ahead of you at that price. `--passive-fill through` lets a resting order fill only when
the market trades *through* its price; `--touch-fill-pct` puts a probability in between. Under the conservative rule,
passive suffered adverse selection: its resting buys filled exactly as the price fell through them, and it cost +1.3
bp vs VWAP while TWAP was −3.2.

**48. ★★ What is price-time priority and how does your book apply it?**
Best price first; at the same price, earlier first. A taker walks the best opposite level's FIFO from the head,
trading `min(maker leaves, remaining)` at the **maker's** price, then the next level. A replace that only reduces
quantity at the same price keeps its place (`OrderBook::reduce`). A price change or size increase loses it (out,
REPLACED, back in at the tail).

**49. ★★ What are DAY, IOC and FOK?**
DAY rests until filled, cancelled or the day ends (expired at the next IST date). IOC trades what it can immediately
and the remainder is CANCELLED. FOK first asks `fillable()` (the same walk, read-only) and cancels without trading if
the whole quantity is not there.

**50. ★★★ How do you avoid look-ahead bias?**
Structurally: the replay hands over one tick at a time, and profiles come only from whole earlier days
(`plan_run(..., history)`). `--bar-stamp close` stamps a bar when its close and volume are known. Then by test:
`test_no_look_ahead` changes every tick after 12:00 and requires every earlier fill to be identical, for all five
algos. The TCA recomputes walk-forward profiles and fails on any difference.

**51. ★★★ Your results say VWAP beat the benchmark by 3 bp. Is it a better algorithm?**
No. With 6 days and an sd of 2–4 bp, the differences are noise. A paired sign-flip test on 6 days cannot reach a
p-value below 0.031, and nothing survives a Holm correction for 8 comparisons. The −26 bp vs arrival is the market
falling that week. On rising synthetic days the same schedules cost +50 to +90 bp. I report no winner.

**52. ★★ Execution quality vs profitability?**
Execution quality is the cost of doing a given parent order against benchmarks (arrival, VWAP, spread paid,
completion). Profitability is whether the trade was worth doing. An execution desk is judged on the first. A
strategy that "makes money" because the market rose during the window has not executed well.

### F. OMS, risk and failure scenarios

**53. ★ What are the order states?**
PENDING_NEW, WORKING, PARTIALLY_FILLED, PENDING_CANCEL, PENDING_REPLACE, FILLED, CANCELLED, REJECTED, UNCERTAIN.
Only exchange reports move an order, apart from the two client requests, which the OMS applies before sending.

**54. ★★ A fill arrives while a cancel is pending. What happens?**
It is applied: the order stays PENDING_CANCEL with fewer leaves, and its reservation shrinks to the new leaves. If
the fill completes the order, it becomes FILLED, and the exchange's later CANCEL_REJECT TooLateToCancel is counted
and changes nothing. The reservation is never released early, because a cancel can lose the race.

**55. ★★ How do you detect duplicate execution reports?**
Exec ids come from one exchange-wide counter and only increase. A report whose exec id is not newer than the last
one applied to that order is dropped before any state change. Risk follows the OMS by difference, so even a report
that slipped through could not move the position twice. A FILL whose cum qty disagrees with what the OMS has seen
means one went *missing*: the order goes UNCERTAIN instead of guessing.

**56. ★★ The connection drops. Why not just resend the open orders?**
Because some may have reached the exchange: a resend would duplicate them, and that over-executes. Instead: mark
UNCERTAIN, keep the reservations, send nothing new, log on with the last exec id (the exchange replays what was
missed before acknowledging), ask STATUS for whatever is still uncertain, and resume only when nothing is. The
exchange also refuses a repeated client order id, in case a client ever does resend.

**57. ★★ How do you prove no order was duplicated across a failure?**
`tools/check_two_process.py` compares two independent counts: the exchange's own totals (orders accepted, fills
executed, participant shares) and the sum over the OMS states rebuilt from every journal. In 12 failure-injection
runs (loss on both lines, connections cut up to five times, orders left resting across cuts, multicast, threads,
the anonymous protocol) they were equal, and no client order id was accepted twice.

**58. ★★ What happens after a restart of the trading process?**
Replay the journal into a scratch OMS to find the highest exec id; log on with it (the exchange replays the rest);
replay again into the live OMS; mark live orders UNCERTAIN; reconcile with STATUS. An order journalled but never sent
gets NOT_RECEIVED → REJECTED, and its reservation is released. Nothing is resubmitted (`test_trading_process_restart`).

**59. ★★ The kill switch trips. What exactly happens?**
Total P&L (sells − buys + position × last) ≤ −max_loss, or a drawdown limit, trips it at the next risk-increasing
decision. It latches: new orders are refused (cancels still pass), and with `--risk-state` it is written atomically
(temp file, fsync, rename, fsync of the directory), so a restart stays tripped. Only `--reset-kill-switch WHY` clears
it, and if the loss is still there it trips again. Limitation: it does not cancel working orders.

**60. ★★★ What stops over-execution, end to end?**
Five layers, each sufficient against a different bug: (1) strategies count filled + working; (2) risk refuses a
child that would take filled + working past the parent; (3) reservations stay through pending cancels and uncertain
orders; (4) nothing is resent after a reconnect; (5) the exchange refuses a repeated ClOrdID. Since the final phase,
every pipeline-day also checks that filled ≤ parent and that the peak worst-case exposure stayed within its limits,
and `mini_oms` exits with status 3 if not.

### G. Architecture and trade-offs

**61. ★★ Why does risk follow the OMS instead of reading reports itself?**
One state machine. The OMS already filters duplicates and illegal transitions. `RiskEngine::sync` takes the OMS's
result for an order and applies only the difference, which makes it idempotent. A second interpretation of the
reports would be a second chance to disagree.

**62. ★★ Why keep the old "touch" fill model?**
As a regression mode: `--fill-model touch` reproduces the Phase 0 outputs byte for byte, so every later change can be
proven not to have altered behaviour it was not meant to. The final validation still checks the six checksums for
both models.

**63. ★★★ The synthetic depth: how do you stop it from misleading you?**
By saying so everywhere (it is printed in the run header), making every parameter a flag, and measuring the
sensitivity: thinner depth raises costs by up to 0.7 bp, and impact ×10 costs POV +9.5 bp more than TWAP. Results are
"what happens if depth looks like this", not a forecast. Synthetic instruments in the desk are labelled synthetic in
every output.

**64. ★★★ What would you change with more time?**
Measure on isolated cores of a bare-metal Linux box before deciding anything about threads; a native iceberg in the
exchange; an exchange-side journal so its sessions survive a restart (today a restart halts clients by design);
kill-switch-triggered cancel-all; account risk sharded by account or with credit allocation instead of one risk
thread; more history for VWAP profiles; and a real order book data source instead of synthetic depth.

**65. ★★★ What is the weakest part of the project?**
The data: one stock, about 7 days of free 1-minute bars, a modelled spread and synthetic depth. Every cost number is
about the model, and no strategy comparison is statistically supported. The engineering (lifecycle, recovery, risk,
determinism, measurement) is what the project demonstrates, not the trading results.

---

## 6. Failure scenarios at a glance

| scenario | behaviour | evidence |
|---|---|---|
| one UDP line dead | the other line carries everything, no recovery needed | `test_md_recovery: one_line_dead_needs_no_recovery` |
| both lines lose the same tick | TCP retransmit; out of window → snapshot; no service → stale, no trading | `network/loss_both_lines`, `snapshot_fallback`, `stale_feed` |
| out-of-order packets | held in the arbiter, released in order | `test_md_feed`, `test_md_recovery` |
| recovery buffer overflow | oldest hole skipped and counted, snapshot resync | `test_recovery_buffer_overflow` |
| disconnect before ACK | UNCERTAIN → STATUS → resolved, never resent | `test_disconnect_before_ack_order_reached_exchange` |
| disconnect after fill, before report | replay from last exec id fills the gap | `test_disconnect_after_fill_before_report` |
| duplicate submission / report | exchange refuses the ClOrdID; OMS drops the exec id | `test_exchange_refuses_duplicate_client_order_ids`, `test_duplicate_and_unknown_reports` |
| trading process restart | journal replay + reconcile | `test_trading_process_restart`, `integration/journal` |
| exchange restart | unknown session → Failed (halt) | `test_exchange_restart_fails_reconciliation` |
| loss limit breached | kill switch latches, persists, needs an explicit reset | `risk/kill_*` |
| account limit across instruments | serialised decisions, never exceeded | `test_shared_gross_limit_across_symbols`, `desk/desk_tight` |

## 7. Numbers to remember (final validation, Release build, this machine)

See the [README results table](../README.md#verified-results) for the final measured values and their sources.
Quote them with the machine: a 4-vCPU WSL2 VM on a laptop (Ryzen 7 6800H), loopback only, no isolated cores.

## 8. What not to say

- "Production-ready", "low-latency trading system", "exchange-certified": none are true.
- "VWAP is better than TWAP": not supported by 6 days.
- "Multithreading made it faster": it made latency worse here, and throughput better.
- "Lock-free": the ring is *wait-free* (a stronger, specific claim); the risk engine uses a mutex or a single owner.
- "FIX": the concepts follow FIX (ClOrdID, ExecID, CumQty, LeavesQty); the protocol is not FIX.

## 9. Resume bullets (completed and verified work only)

- Built a C++17 trading simulator (exchange, UDP A/B market data with TCP gap recovery, five execution algorithms,
  atomic check-and-reserve pre-trade risk, OMS with a nine-state order lifecycle, write-ahead journal), verified by
  29 test suites under three build types, AddressSanitizer/UBSan and ThreadSanitizer.
- Designed a binary TCP order protocol with session resume, replay by execution id and client-order-id
  deduplication; 12 failure-injection scenarios (packet loss, repeated disconnects, stale feeds) reconciled exactly
  across processes, with no duplicated orders or double-counted fills.
- Profiled with perf, strace and paired benchmarks; replaced a syscall-per-record journal with a memory-mapped one
  (1.0 → 0.2 µs per record, same crash durability) and rejected optimizations that won micro-benchmarks but lost
  end to end; measured that a wait-free SPSC pipeline trades latency for throughput on a 4-vCPU VM.
