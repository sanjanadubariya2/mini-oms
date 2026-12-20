# Interview prep: mini_oms

Practise drawing the README diagram from memory, then trace one tick through it out loud
in about 2 minutes. Every number below comes from this repo's own runs; check
`results/analysis.md` again after any new run.

## 30-second pitch

> I built a small end-to-end trading stack in C++17. An exchange process replays a week of real
> RELIANCE 1-minute data over UDP on two redundant lines. A trading process arbitrates the two lines,
> normalises the ticks, and runs TWAP and VWAP execution algos. Every order goes through pre-trade
> risk, is sent over TCP and tracked in an OMS. I measured latency at every stage: about 180 ns
> tick-to-trade in one process, about 40 µs over real sockets, most of it the kernel. I also
> benchmarked the algos against market VWAP in Python, which checks the C++ numbers to the paisa.

## Trace one tick (2 minutes)

1. **Exchange** reads bar 10:05, turns it into a `Tick` (prices in paise, synthetic bid/ask
   5 paise around the close) and sends it as a 48-byte UDP packet with sequence number N, on **both** line A and line B.
2. **MdReceiver** wakes from `poll()` and stamps the receive time. **FeedArbiter** passes on the
   first copy of N and drops the second as a duplicate. If N-1 never arrived, N is held for up to 10 ms
   in case N-1 comes on the other line. After that N-1 is counted as lost and N goes on.
3. **Feed Handler** checks the sequence number (counts gaps, drops stale ticks), rejects bad prices
   (crossed book: ask below bid; zero or negative prices) and updates `MarketState`: best bid/ask, last price, volume, running VWAP.
4. **Strategy** (TWAP/VWAP): the schedule says that by 10:05 we should have bought, say, 610 of 5,000.
   Filled plus open orders = 540, so it creates an intent: buy 70 at market, capped at the child-order size.
5. **Risk**: the kill switch is off, quantity and value are under their limits, and the worst-case position
   (current position + open buys + this order) stays ≤ 5,000. The intent passes.
6. **Execution** registers the order with the OMS (status NEW) and sends a 30-byte `NewOrder` over TCP.
7. **Exchange** decodes it from the byte stream, fills at the ask and sends back ACK, then FILL.
8. **OMS** applies ACK → FILLED, updates position and average price exactly in paise, and logs the fill.
   The next strategy decision sees the new position.

## Likely questions

**Why UDP for market data but TCP for orders?**
Market data is one-to-many and only the latest value matters: a retransmitted old price is
useless, so UDP plus A/B redundancy is better than TCP's in-order retransmission, which stalls everything behind one lost packet.
Orders must arrive exactly once and in order, and each needs an answer, so TCP. Real exchanges do the same:
multicast feeds and TCP order entry (FIX or a binary protocol).

**What happens if a packet is dropped?**
Two lines carry the same data, so most single drops are covered by the other line: with 5% loss on each
line, one line alone loses 125–137 of 2,625 ticks, both together 3–8. A gap holds later ticks for up to 10 ms,
then they're released and the missing tick is counted as lost. The strategy targets "how much should be done
by *now*", so a missed tick just means the next order is a bit larger. In production you'd request a
retransmission or rebuild from a TCP snapshot.

**Why integer prices?**
`0.1 + 0.2 != 0.3` in binary floating point. Position, average price and P&L must add up exactly, and
two systems must agree to the paisa. The CSV loader even parses `"1412.30"` without going through `double`.

**Where is the slowest step, and how would you make it faster?**
The TCP `send` takes about 23 µs. All the trading logic together takes about 100–150 ns. The cost is system calls and the
loopback stack in a VM, so the fixes are about the kernel, not the C++: kernel bypass (Onload, DPDK, ef_vi),
busy-polling instead of sleeping in `poll`, pinning threads to isolated cores, and a real NIC instead of WSL2.
At the code level it already allocates zero memory on the hot path, which a test checks.

**How do you make sure you never send an order twice, or overshoot?**
Open orders count as done for the strategy (`target − (filled + open)`) and count toward the risk position limit
as a worst case. Ten orders sent at once can't each pass a check that only looks at filled quantity.

**TCP is a byte stream. How do you know where one message ends?**
Every message starts with a header whose `length` covers the whole message. `StreamDecoder` buffers bytes
and hands out only complete messages. Tests feed it one byte at a time, several messages at once, and garbage.
A length that can't be valid closes the connection, because after that the stream can't be trusted.

**What is TCP_NODELAY and why set it?**
It turns off Nagle's algorithm, which holds back small writes so it can batch them. For a 30-byte order that
batching is pure added delay.

**What's a late fill?**
The exchange fills at the price when the order *arrives*. If a new tick was published in the meantime, the
fill lands on it. At 10,000 ticks/s (100 µs per tick) 30–46% of orders fill late, at 2,000/s about 2%, and at 500/s only a handful (1–58 of 858).
That's latency turned into money: the price you decided on isn't the price you got.

**TWAP or VWAP: which was better?**
On cost there was no detectable difference: −3.3 vs −2.9 bps against VWAP, t = 0.21 over 6 days. On tracking the
volume curve, VWAP was *worse* (6.8 vs 5.0 pp). Between 09:30 and 15:00 the profile is nearly flat with
one-off spikes (one bucket held 12.9% of the volume on 12-10, and a block trade put 16.9% into 11:30 on 12-16),
and a 1–5 day average copies those into the following days. The fixes are a longer history, a median or capped profile, blending with flat,
and including the open/close where the real U-shape is (2.9× the window's volume per minute at the close).
*Saying this unprompted is a strong signal: you measured, found something unexpected and explained it.*

**Why is the cost vs arrival −26 bps?**
The stock fell about 5% over the week, so buying through the day beat buying everything at 09:30.
It measures how far the market moved, not execution skill. Over a week that rose it would look terrible.

**Why `steady_clock` and not `system_clock`?**
`system_clock` can jump (NTP adjustments, manual changes), so a duration could come out negative.
`steady_clock` is monotonic. On Linux it reads `CLOCK_MONOTONIC` through the vDSO with no system call, about 20–30 ns,
and I measure that overhead and print it with the table.

**Why report p99 and max, not the average?**
Latency has a long right tail, and the slow orders are the ones that lose money. Here p99 is 3–10× p50 and
the max reaches milliseconds (scheduler, interrupts, VM). An average hides all of that.

**Why does the kill switch stay on once tripped?**
After a loss limit is hit, a human should decide to restart. An automatic reset on a price bounce would
start trading again in exactly the conditions that caused the loss.

**How did you test it?**
15 test executables with no framework, run by `ctest`: unit tests per box, every arbiter edge case, real UDP
and TCP over localhost, an allocation counter that replaces `operator new`, and regression checks: each phase had to
reproduce the previous phase's output exactly before moving on. Then the Python script independently
recomputes every benchmark.

**How would you scale it to 500 symbols?**
Shard by symbol: one feed thread passes ticks to strategy threads through lock-free single-producer
single-consumer queues, each thread pinned to its own core, one risk check per account
shared by all of them, with atomic position updates or a single risk thread. The boxes already talk through
plain structs and interfaces (`OrderGateway`), so the threading changes how they're connected, not the boxes themselves.

**What would you build next?**
Cancel/replace and limit-order strategies (passive fills, queue position), a fill model with a volume cap and market impact,
retransmission or snapshot recovery for the feed, longer history to settle the TWAP vs VWAP question, and
kernel-bypass networking for the latency.

## Weak spots they may probe (own them)

- 1-minute bars with a synthetic spread, not real quotes: costs are about *schedule* timing, not market impact.
- Each order fills in full at the touch, with no queue position or impact.
- 6–7 days of one symbol: no statistically meaningful comparison between the algos.
- Latency measured in a WSL2 VM over loopback: the split between code and kernel is real, the absolute numbers aren't.

## Numbers to remember

| | |
|---|---|
| data | RELIANCE, 2,625 1-minute bars, 7 days |
| orders | 858 child orders, all filled, 0 rejects |
| tick-to-trade p50 | ~180 ns in-process · ~41 µs over UDP+TCP |
| strategy / risk p50 | 30 ns / 30 ns (clock read ≈ 20–30 ns) |
| TCP send p50 | ~23 µs |
| `-O0` / `-O2` / `-O3` | 530 / 180 / 170 ns tick-to-trade |
| A/B with 5% loss each | 3–8 of 2,625 lost (one line: 125–137) |
| late fills at 10k ticks/s | 30–46% (5 runs) |
| cost vs VWAP | TWAP −3.3 bps · VWAP −2.9 bps (6 days, not significant) |
| tracking gap | TWAP 5.0 pp · VWAP 6.8 pp |

## Upgrade Phase 0: auditing and benchmarking (concepts to explain)

**How do you benchmark latency honestly?**
- Fix the workload: same data, same configuration, same build.
- Record the environment: CPU, VM, compiler, flags, clock source.
- Repeat the run (5× here) and report the **median across runs** of p50 and p99, plus the *range* of p99.
- Never quote a single run's maximum: on a laptop VM, maxima of 2–150 µs are preemption noise.
- Say what each interval includes. For example, the "round trip" here starts *before* `send()`, so it contains the 23 µs syscall.
  I found my own README had that wrong and corrected it.

**What is the measurement floor?**
One `steady_clock::now()` costs ~20–30 ns here (TSC via vDSO, no syscall), and it sits inside every interval. A 30 ns
"feed handler" time means "below what this method can resolve", not "30 ns of work". For smaller things you'd batch many
iterations per timestamp, or read `rdtsc` directly.

**Debug vs RelWithDebInfo vs Release?**
`-O0` / `-O2 -g` / `-O3`. `-g` only adds debug symbols and doesn't slow the code. Tick-to-trade p50 is 531 / 181 / 170 ns: the big win is
`-O0` → `-O2` (inlining, keeping values in registers). `-O3` adds little here because the hot path is short and branchy.
`NDEBUG` removes `assert`s, so run the tests in Debug too: they pass in all three.

**Why does deterministic replay matter, and how did you prove it?**
Firms replay recorded market days to regression-test strategy changes, investigate incidents and answer
regulators. If the same input can give a different output, you can't tell a real change from noise. Here file-mode
output is byte-identical across repeat runs and -O0/-O2/-O3, and a SHA-256 file locks it in for later phases.

**Where does nondeterminism come from?**
- Wall-clock timers: the A/B hold timeout, and network scheduling (late fills vary 1.5× between identical runs).
- Iterating unordered containers.
- Uninitialised struct padding sent on the wire.
- Random-number *distributions*: `std::uniform_real_distribution` is implementation-defined, so the same seed can give
  different drops on another standard library (bug B7).
- Floating-point summation order.

**Bugs the audit found that make good stories** (details in `docs/UPGRADE_ROADMAP.md`):
- **Validate before you act (B1).** The in-process exchange saw each tick *before* the feed handler rejected bad ones.
- **Price risk at the worst case (B3).** A marketable limit is checked at its limit price, but it executes at the touch.
- **Never block in a single-threaded event loop (B5).** One client that stops reading could stall the whole exchange for 5 s.
- **Lifecycle races (B6).** The exchange exited when no session was connected, between one day's session and the next.
  It was reproduced 1 time in 3, only at full speed.

## Upgrade Phase 1: the limit order book (concepts to explain)

Everything here is the *simulated* exchange in this repo. Say so in the interview: "I built a price-time priority
book; the depth other traders would provide is a model, because minute bars have no order book."

**What is price-time priority?**
Better price first; at the same price, earlier order first. A buy at 1319.10 trades before a buy at 1319.05; two
buys at 1319.05 trade in arrival order. The trade happens at the **resting (maker) order's price**: an aggressive
buy limit at 1320 that meets an ask at 1319.05 pays 1319.05. Most equity exchanges, NSE's included, match like this
at their core, with many extra rules around it that this simulator does not have.

**Walk me through matching a market buy for 250 shares.**
Look at the best ask level (`asks_.begin()`). Walk its FIFO from the head: each order gives
`min(its leaves, what I still need)` at its price. A filled maker is unlinked and its slot freed; an emptied level
is erased and the walk moves to the next ask. Stop when filled or the book is empty. A market order never rests,
so anything left is cancelled (IOC remainder) and reported as CANCELLED with the quantity.

**Why `std::map` for price levels and not `unordered_map`?**
Matching needs levels *in price order*: best first, then next best. `unordered_map` has O(1) lookup but no order,
so finding the next best price is a scan. `std::map` gives `begin()` = best price in O(1), insert in O(log L), and
**stable nodes**: a pointer to a level stays valid until that level is erased. I store that `Level*` in each order's
slot, so cancelling never searches the tree. L is small here (about 10 synthetic levels plus participants), so
log L is 3–4 comparisons.

**What would you use in a real low-latency engine?**
Usually a flat array "ladder" indexed by `(price − base) / tick`: O(1) everything, cache-friendly, no tree. It
needs a bounded price band and recentring when the price drifts. I chose the map because the price moves ~5% over
my week of data and correctness came first; the benchmark gives the numbers to argue about. Mention you'd measure
before switching.

**Why an intrusive linked list per level instead of `std::deque` or `std::list`?**
- `deque`: O(1) at the ends, but cancelling from the middle is O(n).
- `list`: O(1) cancel with a saved iterator, but one heap allocation per order.
- Intrusive list: `prev`/`next` live inside the order's slot in a preallocated `vector`, so add/cancel are O(1) with no
  allocation, and freed slots are reused via a free list.

**What is a generational id?**
Order id = `(generation << 32) | (slot + 1)`. Lookup is an array index plus one compare. When a slot is freed its
generation increments, so a stale id (an old order whose slot now holds a new order) fails the check instead of
cancelling someone else's order. It's the ABA problem solved without a hash map.

**Iterator invalidation: what can go wrong?**
- `std::map`: erasing a level invalidates only iterators/pointers to *that* level. Others are untouched.
- `std::vector`: growing it reallocates and invalidates **all** references. So the book holds *indices* into `slots_`,
  never references, across any call that can add an order, and reserves capacity up front.
- A classic bug: erasing from a map while iterating it. The sweep takes `begin()` afresh after each erase.

**How did you keep it allocation-free?**
`std::pmr`: a `monotonic_buffer_resource` over one preallocated buffer, with an `unsynchronized_pool_resource` on
top that recycles freed map nodes. Order slots, outboxes and scratch vectors are reserved. A test replaces global
`operator new` and proves zero allocations over thousands of orders after warm-up. It caught a real case: the OMS
fill log was sized at one fill per order, but on a book one order can fill in several pieces.

**DAY, IOC, FOK?**
- DAY: rests until filled, cancelled, or the trading day ends (expired at the first tick of a new date).
- IOC (immediate or cancel): trade what you can now, cancel the rest. Market orders here are treated as IOC.
- FOK (fill or kill): all of it now, or nothing. Checked with a read-only pre-walk (`fillable`) before trading, so
  a FOK never partially fills.

**What is self-trade prevention?**
A firm must not trade with itself (it creates fake volume and can be manipulation). If a session's incoming order
would hit its own resting order, the engine cancels the resting one and continues. Real exchanges offer several
policies (cancel newest, cancel oldest, cancel both); this one implements cancel-resting only.

**Why checked arithmetic, when the numbers are small?**
`price × qty` in paise is an `int64`. Rs 1 crore × 1 crore shares would overflow, and signed overflow is undefined
behaviour in C++. The engine rejects any order whose worst-case notional would not fit (`__builtin_mul_overflow`),
so every multiplication after validation is safe. The constructor also checks that the configured maximums fit.

**How does the synthetic liquidity work, and what's wrong with it?**
Every tick, the engine removes last tick's synthetic orders and posts 5 levels per side from the tick's bid/ask,
each `max(100, 1% of the bar's volume)` shares. Weaknesses to admit:
- It's invented: real depth varies by time of day and reacts to your orders.
- No persistent impact: liquidity you take reappears on the next tick.
- No queue position: a passive order fills only when the price moves through it, never by trading volume at its price.
- Results move with the parameters, so I report a sensitivity table rather than one number.

**What changed when two algos shared one book?**
They compete for the same liquidity on the same tick. The first version always ran TWAP before VWAP, so on a thin
book TWAP took everything. Now the first mover per tick comes from a hash of the tick's sequence number:
deterministic (same replay, same result) and fair over time. A plain alternation would have been unfair, because a
5-minute bucket with an even number of ticks would give every bucket start to the same algo. The new test proves
the fix: it fails with the old fixed order.

**Why keep the old fill model?**
Regression safety. `--fill-model touch` reproduces the Phase 0 outputs byte for byte (checked by SHA-256). If a
result changes under `book`, I know it's the model, not a refactoring bug.

**A regression the benchmark caught: one byte, one page fault.**
Adding `tif` (1 byte) grew `Order` from 56 to 64 bytes because of alignment padding. 64 × 64 = 4,096, so each
pipeline's 64th order of the day now started a fresh 4 KiB page, and the first write to a fresh page is a page fault
(~2 µs on WSL2). Order-send p99 went from ~0.6 to ~1.8 µs in touch mode, with p50 unchanged. To find it:
- I built the old commit and the new code, and ran them back to back on the same machine, to rule out machine drift.
- I dumped every sample: 8 → 13 slow orders, at the **same order indices every run**. Deterministic outliers point to
  memory, not scheduling.
- I worked out the struct sizes, which gave the page arithmetic.

The fix is standard low-latency practice: **pre-fault** reserved memory at day start, so every page is mapped
before trading. My first attempt (`resize()` then `clear()`) fixed the OMS but **not** the order book: the
benchmark still showed one slow `add` every ~46 calls, which is one per page of 88-byte slots. The likely cause: freshly
mapped pages already read as zero, so zero-filling them can be optimised away and then no page is ever touched (I
measured the effect but did not confirm the exact mechanism in the generated code). The reliable version (`include/prefault.h`)
writes one byte per page through a `volatile` pointer. A test counts minor faults with `getrusage`: filling 8 MiB
takes 2,048 faults after `reserve()` and 0 after `prefault()`. Lessons:
- `reserve()` gives you address space, not resident memory.
- "I fixed it" needs a measurement that would show it isn't fixed.
- p99 over 858 samples is the 9th-worst sample, so a handful of deterministic events can move it.
- Check `sizeof` when you add a field.

## Upgrade Phase 2: order lifecycle (concepts to explain)

**What changed, in one breath.** The OMS went from "NEW → ACKED → FILLED" to a nine-state machine with client
cancel and replace requests on the wire, exchange order ids and exec ids on every report, and a rule for every race.
Nothing a strategy does changed (they still send market orders), so both fill models reproduce the previous phase's
outputs byte for byte; the new paths are proven by `tests/test_order_lifecycle.cpp`.

**How it maps to FIX (concepts only: this is not FIX, and no FIX compliance is claimed).**

| FIX concept | here | the difference |
|---|---|---|
| ClOrdID (11) | `cl_ord_id` / `Order::id` | FIX gives every cancel/replace its *own* ClOrdID and links it with OrigClOrdID (41). Here one request per order is allowed at a time, so the order's id identifies the request. Simpler, but you can't pipeline two replaces |
| OrderID (37) | `exch_order_id` | same idea: assigned by the exchange on acceptance, 0 for a rejected order |
| ExecID (17) | `exec_id` | unique per exchange event; here it also only *increases*, which makes duplicate detection a single compare (`exec_id <= last_exec_id` → drop). FIX only promises uniqueness |
| OrderQty (38) / CumQty (14) / LeavesQty (151) | `order_qty` / `cum_qty` / `leaves_qty` on every report | same invariant: `leaves = order_qty − cum` while live, 0 when terminal. A replace's `new_qty` is the new *total* (like FIX), so it must exceed what has filled |
| OrdStatus (39) | `OrderStatus` | the OMS derives it; the wire carries the event (`ExecType`), not the status |
| ExecType (150) | `ExecType` | ACK≈New, FILL≈Trade, CANCELLED≈Canceled, REPLACED≈Replaced, REJECT≈Rejected. No PendingCancel/PendingReplace *reports*: those are OMS-local states |
| OrderCancelReject (35=9), CxlRejResponseTo (434), CxlRejReason (102) | `CancelRejectMsg`, `response_to`, `reason` (`TooLateToCancel`, `UnknownOrder`, `InvalidReplace`) | same split: a refused cancel or replace is its own message, not an execution report |

**The races (be ready to draw them).**
- *Fill vs cancel.* The cancel is in flight and the order trades. The exchange processes events in order: the fill
  is reported, then either CANCELLED for the rest or CANCEL_REJECT "too late" if nothing is left. The OMS applies the
  fill while PENDING_CANCEL and treats a late reject for a terminal order as expected, not as an error. Tested over
  real TCP by ticking the exchange before it reads the cancel from the socket.
- *Why a pending cancel keeps the risk reservation.* Until the exchange confirms, the order can still fill. Releasing
  early would let risk approve new orders against quantity that might still execute: double exposure.
- *Pending replace reserves max(old, new).* Either outcome must be inside what risk approved.
- *Replace below what has filled.* The client asked for 40 total believing nothing had filled; the exchange already
  filled 40. Exchange answers InvalidReplace after the fill report; the OMS goes back to the old terms.
- *Duplicates.* A resent report must not double-count a fill: idempotency by exec id, checked *before* any state
  change. An "unknown order" report is counted and ignored: never invent an order from a report.
- *Lost connection.* Live orders become UNCERTAIN: they keep their reservation, accept only reports consistent with
  what the OMS has seen, and nothing new is sent. Resolving them needs an order-status / replay protocol: Phase 3.

**Book rules for replace (matches common exchange practice, but simulated).** Quantity down at the same price keeps
time priority (`OrderBook::reduce`: change leaves and the level total, O(1), no unlink). A price change or quantity
increase loses priority: remove, report REPLACED, re-enter as a new order, which can trade immediately. Why: an
increase that kept priority would let you jump the queue with size you didn't have there.

**C++ points.**
- `enum class` states and an exhaustive `switch` without `default`: `-Wswitch` (in `-Wall`) flags a missing case if a
  state is added. Transitions are data checks (`is_terminal`, the expected pending state), not scattered `if`s.
- Wire structs: `#pragma pack(1)`, `static_assert` on size and trivially-copyable, decoded with `memcpy` (no
  unaligned access, no strict-aliasing UB). Every enum byte is range-checked on decode: never trust the peer.
- `std::pmr::unordered_map` node references stay valid across rehash, so the engine can hold a `ClientOrder&` while
  matching inserts other entries. Iterators would not be.
- Invariants as code: `OMS::check_invariants()` recomputes cum qty, notional, position and every reservation from the
  fill log and compares; the randomised test calls it after each of 3,000 steps.
- Money: per-order `cum_notional` is exact in paise; the average is rounded once, half up, for display
  (`rounded_avg_price`). Never accumulate a rounded average.

**Numbers (paired A/B against Phase 1 on the same machine state, see results/analysis.md).** `ExecReport` 46 → 86 bytes
on the wire. In-process tick-to-trade: touch +16% at p50 (~40 ns), book +3% (p99 unchanged). Engine `add_order` at
benchmark scale (300,000 resting): p50 ×1.8, because each maker fill now touches a cold per-order record. Know the
fix (derive cum and exchange id from the book entry) and why it was not worth doing at < 900 orders a day.
Engine cancel ~1 µs, replace 0.75–1 µs p50 on a throttled laptop. Say "measured on battery, paired", not a clean number.

## Upgrade Phase 3: market-data and order-session recovery (concepts to explain)

**What changed, in one breath.** Before, every network failure was either fatal or silent. Now:
- a lost UDP tick is recovered (from the other line, by retransmission over TCP, or from a snapshot), and if it
  can't be recovered the feed is marked stale and nothing trades on it;
- a dropped order connection is reconnected with backoff, logged on to the same exchange session, the missed
  reports are replayed, and anything still in doubt is asked about (STATUS). Nothing is ever resent automatically;
- every order event is written to a journal before it is sent, so a restarted process can rebuild its OMS.

All of this is a simulation of the ideas (FIX session layer, exchange retransmission and snapshot services). It is
not FIX and not NSE/BSE's actual recovery protocol.

**TCP reliability is not an execution guarantee (the key answer).** TCP promises that bytes written on *one
connection* arrive in order or the connection breaks. It says nothing about:
- *what happened to bytes in flight when it breaks*: your order may or may not have reached the exchange; the fill
  report the exchange sent may be in a kernel buffer that is now gone;
- *what the peer did with them*: "delivered to the socket" is not "accepted by the matching engine";
- *anything across connections or restarts*: a new connection starts with no memory.

So the application needs its own identity and sequencing on top: a session key that outlives connections, exec ids
to replay from ("send me everything after exec id 812"), client order ids the exchange deduplicates, and a way to
ask "what is the state of order 17?" That is what FIX's session layer (MsgSeqNum, ResendRequest, OrderStatusRequest)
exists for. Here, replay is keyed on exec ids instead of a separate message sequence number: they already order a
session's reports.

**Why never resend.** After a disconnect you do not know whether an in-flight order arrived. Resending risks a
second order: a doubled position. Ask instead: replay tells you about everything the exchange did, STATUS answers
`NOT_RECEIVED` for an order it never saw. The exchange also rejects a repeated client order id (defence in depth),
but the client does not depend on it. If the exchange itself restarted (new instance id / UNKNOWN_SESSION), the
answers can't be trusted, so the pipeline **halts** rather than guessing. Halting is a feature: a human decides.

**UNCERTAIN orders and reservations.** During an outage live orders are UNCERTAIN: they keep their risk reservation
(they may still fill) and nothing new is sent. Reconciliation resolves each one from replayed reports or STATUS.
Trading resumes only when none are left.

**The journal (write-ahead log).**
- Record the intent *before* sending: if you crash after sending but before writing, you have an order you don't
  know about. Write first, then send; on restart, any order in the journal without a final report is UNCERTAIN.
- Records are length + type + payload + CRC-32. A crash mid-write leaves a torn last record; replay stops there and
  truncates it. (Limitation: a corrupt record in the middle looks the same.)
- Durability is a policy, not a yes/no: `write()` survives a process crash (the data is in the kernel's page cache);
  only `fsync()` survives power loss. Measured: ~1 µs per record without fsync, ~2.5 ms with it on this disk. 2.5 ms
  per order would dominate tick-to-trade, so the default is no fsync; the real-world answer is group commit (one
  fsync for a batch) or a battery-backed / replicated log.
- On `/mnt/c` (WSL's 9p filesystem) a plain write costs 0.5 ms. Where you put the file matters more than the code.

**Market-data recovery: three tools, cheapest first.**
1. A/B arbitration: the same feed on two lines, take whichever copy arrives first. Free, but both can lose the same
   tick.
2. Retransmission: ask a TCP service for the missing range. Exact, but a round trip (~0.1 ms here) plus the wait
   for line B first (10 ms).
3. Snapshot: if the range has aged out of the server's window, take the current state and skip the gap. You lose
   the ticks in between (here: their volume). Stale: if neither works, mark the data unreliable and stop trading on
   it.

Recovery makes the data complete, not on time. A gap is only visible when the next tick arrives, then you wait for
line B, then ask. Decisions on recovered ticks go out late: at 500 ticks/s (2 ms per tick) late fills were as high or
higher with recovery than without; at 50 ticks/s, where the ~11 ms recovery fits inside one tick, recovery had far
fewer (2 vs 25). The answer depends on how recovery time compares with the time between updates. Say this before
they do.

**A bug worth telling (B12, livelock).** The benchmark hung at 99% CPU. A snapshot older than the hole was being
accepted as "recovery", the hole was still there, so it asked again, forever. Fix: a snapshot must reach the end of
the hole or the feed goes stale, and retries are rate-limited. Lesson: every recovery loop needs a proof of
progress or a bound. A regression test now pins it (`test_unfillable_hole_does_not_loop`).

**A second one (B11).** A duplicate-id reject overtook the original order's ACK on the wire, because the reject was
written directly while the ACK was still queued. Fix: flush the queue before writing the reject. Ordering on one
connection is only guaranteed if *you* keep one output queue.

**C++ points.**
- `BufferedConn` (RAII): owns the socket and an outbound queue; handles partial writes, `EINTR` (retry), `EAGAIN`
  (queue and ask `poll` for `POLLOUT`), and a bounded queue (a slow consumer is disconnected rather than growing
  memory without limit or blocking the exchange: B5).
- `IoOps`: send/recv as a small struct of function pointers, so tests can script "the kernel accepted 3 bytes" or
  "EINTR twice" without a real network. Dependency injection without virtual calls on every send.
- State machines as `enum class` + one function that moves between states (gateway: Down / LoggingOn / Up / Failed;
  pipeline: Live / Outage / Reconciling / Failed; feed: Live / Retransmitting / Snapshotting / Stale).
- Bounded everything: arbiter pending ticks, recovery window, retransmit count, reconnect attempts and backoff,
  journal record size. Every unbounded buffer is a memory leak waiting for a bad day.
- Packed wire structs with `static_assert` on size, decoded by `memcpy`; versioned protocol (v4), older peers
  refused explicitly.

**Numbers (results/analysis.md, under background load).**
- Normal path: no measurable change (in-process touch p50 176 → 176 ns, paired); the session layer over TCP: no
  consistent difference within ±6 µs.
- A+B 5% loss: 3–8 ticks lost without recovery, 0 with; recovery ~11–16 ms per hole (mostly the 10 ms wait for B).
- MD retransmit over TCP ~0.1 ms p50; reconnect to Live ~80 µs; reconnect + STATUS for 100 orders ~0.3 ms.
- Fault injection (three cuts over the replay, two sessions each): 6 outages, 6 reconciled, every day fully filled,
  exchange orders = OMS orders, 0 duplicates. The old protocol with one cut: that day's pipelines stopped at 151
  and 164 of 5000.

**Weak spots to own.** Exchange session state is in memory (an exchange restart → client halts, no failover). The
journal doesn't store risk state (kill switch). Snapshot is top of book only. `mini_oms --journal` writes the
journal; the restore path is exercised in tests (`test_journal`), not from the command line.

## Upgrade Phase 4: pre-trade risk (concepts to explain)

**What changed, in one breath.** Risk went from "check this order" to "keep one account's books". Every limit and
the reservation happen in one call, before the order is sent; the reservation follows the order through its
whole life; every decision is logged with a reason code; the kill switch survives restarts and needs a human,
with a reason, to reset it. Simulated controls, modelled on what brokers do; not SEBI's or an exchange's rules.

**How the design prevents over-execution (the key answer).** Several layers, each catching what the one before
misses:
1. *Reserve before send.* `check_and_reserve` approves and reserves in the same call, and the order goes out only
   after that. The next decision already sees it.
2. *Count working orders as if they will fill.* The worst-case long is position + every working buy + this order.
   An order you sent is exposure until the exchange says otherwise.
3. *Release only on confirmation.* A cancel *request* releases nothing; the order can still fill while the cancel
   is in flight (the "fill racing a cancel" case from Phase 2). The reservation goes only on CANCELLED, REJECTED or
   FILLED. A replace holds max(old, new) until it is confirmed or refused.
4. *Uncertain means worst case.* If the link drops, an order's fate is unknown, so its reservation stays. It goes
   only when reconciliation answers (e.g. NOT_RECEIVED → REJECTED).
5. *Cap the parent.* Even if the strategy has a bug and forgets its working orders, risk refuses any child that
   would take filled + working past the parent order. `test_risk` shows it: a strategy that forgets its working
   orders on a delayed link buys more than its 1,000-share parent without the check and exactly 1,000 with it.
6. *Idempotent updates.* Risk does not count reports itself. After the OMS applies a report, risk reads the OMS's
   cumulative view of the order and applies only the difference. A duplicate fill report changes the OMS by
   nothing (ExecID dedup), so it changes risk by nothing.
7. *Below risk:* nothing is resent after a reconnect, and the exchange refuses a repeated ClOrdID (Phase 3).

**Why atomic variables alone are not enough.** An atomic makes *one* read-modify-write on *one* variable
indivisible. A risk decision is a *compound* operation: read position, working buys, working sells, their
notional, the parent's filled and working totals, the live-order count and the rate window; decide; then write
about six of them. Three ways atomics fail:
- *Check-then-act (TOCTOU).* `if (reserved.load() + q <= limit) reserved += q;` Two threads both load 700, both see
  700 + 300 ≤ 1,000, both add: 1,300. Each operation was atomic; the decision was not. `bench_risk` measured it:
  9,967 of 785,284 approvals took the total over the limit in one run.
- *CAS fixes one variable, not two.* A compare-exchange loop can make "add if under limit" safe for one counter.
  But this order must fit the long limit *and* the gross limit *and* the parent. Two CASes in a row are not one
  transaction: if the second fails you must undo the first, and someone may already have been refused because of it.
- *Torn snapshots.* Reading eight atomics one by one gives eight values from eight different moments. No single
  state of the account ever had those values together.

So it needs mutual exclusion over the whole decision (`ConcurrentRiskEngine`: one mutex), or, the low-latency
answer, a **single writer**: one thread owns the account and other threads send it requests through a queue. That
is what the programs here already are: single-threaded, so one call is atomic by construction.

**Two traps worth naming.**
- *ThreadSanitizer finds data races, not race conditions.* The naive atomic version has no data race (every access
  is atomic), so TSAN stays quiet while the logic is wrong. The TSAN build of `test_risk` is clean, which proves the
  mutex version has no data races; the deterministic interleaving test is what proves the logic.
- *A passing race test proves nothing.* The third `bench_risk` run had 0 over-limit approvals out of 1,000,000:
  the threads simply did not overlap. That is why `test_atomics_alone_are_not_enough` replays the bad interleaving
  step by step instead of hoping threads collide.

**B3: valuation price.** The old check valued a sell limit at its limit. A sell limit at Rs 0.01 is marketable:
it trades at the bid (~Rs 1,250), so its real value is 1,000 × 1,250, not 1,000 × 0.01. Now a sell limit is valued
at max(limit, bid), and the price collar refuses a price 99.9% away from the last trade anyway. General rule:
value an order at the worst price it can actually trade at.

**C++ points.**
- *Checked arithmetic.* Signed overflow is undefined behaviour in C++: the compiler may assume it never happens
  and delete your check. `__builtin_mul_overflow` / `__builtin_add_overflow` (GCC/Clang) report it instead; an
  overflow refuses the order (`Overflow`) and never wraps.
- *Fail closed.* An unreadable kill-switch file counts as tripped. A risk system that fails open turns a corrupt
  file into "no limits".
- *Atomic file replace.* Write a temp file, `fsync` it, `rename` over the old one, `fsync` the directory. After a
  crash you have the old file or the new one, never half of one. The directory fsync makes the rename durable.
- *Hot-path discipline.* The decision log is 64-byte POD records in a ring allocated up front: no `std::string`,
  no formatting, no I/O per decision; the CSV is written at day end. Reservations live in a vector indexed by
  order id, pre-faulted.
- *Determinism.* The rate limit uses the market clock (tick timestamps), not the wall clock, so replaying the same
  data gives the same decisions on any machine.
- *Linear P&L.* Loss = sells − buys + position × mark. It is linear in the fills, so it doesn't depend on FIFO vs
  average cost and adds up across strategies sharing an account.

**Measuring the cost honestly.** The risk stage went from 40 to ~111 ns p50 (paired, same session), about +75 ns
tick-to-trade. Variant builds attributed it: the log write ~15 ns, peak tracking ~10–30 ns, the rest spread over
the extra checks. Prefetching saved 9 ns, within the noise, so it was not kept. Say "paired" and "on a loaded
laptop": the absolute numbers are not production numbers.

**A bug the new code found in old code (B13).** In the fault-injection runs, each day showed ~26 "risk rejects",
but the new decision log showed only passes. The old counter was `intents − passes`, so it counted intents held
back while the order link was down. Now they are counted separately. Moral: a structured log with reason codes
turns "the number looks odd" into a finding.

**Weak spots to own.** One account per algo by default (a shared account is tested, not wired into `mini_oms`).
The kill switch blocks new orders but does not cancel working ones. Gross exposure and drawdown are only evaluated
when an order is decided. Market orders are reserved at the touch, and a book sweep can fill worse. Journal restore
adopts orders without re-checking limits.

## Upgrade Phase 5: multithreading (concepts to explain)

**What changed, in one breath.** An optional `--threads mt` mode splits the trading side over five threads (md
receive, feed, strategy, risk + OMS, gateway), each the only writer of its own state, joined by bounded wait-free
SPSC rings. Single-threaded stays the default because, measured on this machine, it is faster at every rate;
threads only won on throughput, and only with the right wait policy. Say that first: the result is the trade-off,
not "I made it faster".

**Draw it like this.** `md → [ring] → feed → [ring] → strategy → [ring] → oms ⇄ [rings] ⇄ gateway`, plus a dotted
arrow oms ⇢ strategy labelled "seqlock". Then say who owns what: the OMS thread is the only one that ever touches
risk or OMS state, so the risk check from Phase 4 still needs no lock: atomic by construction, because only one
thread runs it.

### Atomics

- `std::atomic<T>` gives two things: an indivisible operation on one object (no torn values, no lost increment),
  and an *ordering* constraint on surrounding memory operations (the `memory_order` argument). People remember the
  first and forget the second; the ring buffer is all about the second.
- A plain `bool done` shared between threads is a data race: undefined behaviour, and in practice the compiler can
  hoist the load out of a loop and spin forever. `volatile` is not a fix (no atomicity, no ordering between threads).
- Atomics cover *one variable*. Phase 4's lesson still holds: a risk decision reads and writes ~8 values, so it is
  either under one lock or on one thread. Phase 5 chose one thread.

### Memory ordering (where each one is used here, and why)

- **release / acquire (the ring).** Producer: write the slot (plain memory), then `tail.store(t + 1, release)`.
  Consumer: `tail.load(acquire)`, then read the slot. Release means "nothing before me may be reordered after me";
  acquire means "nothing after me may be reordered before me". When the acquire load *reads the value the release
  store wrote*, everything the producer did before the store is visible to the consumer after the load. That is
  the whole correctness argument, and it is why the slots themselves can be plain memory. The same pair on `head`
  stops the producer overwriting a slot the consumer is still reading.
- **relaxed (own index, statistics).** The producer reads its own `tail` relaxed: only it writes it. Counters
  (pushes, full events) are relaxed: they need atomicity, not ordering.
- **seq_cst fences (the doorbell, Block policy).** Consumer: `sleeping = true`; fence; check ring; sleep.
  Producer: push; fence; if `sleeping`, ring. This is a store → load pattern (Dekker). Release/acquire does *not*
  order a store before a later load of a *different* variable; x86 itself reorders exactly that (the store
  buffer). Without the full fences both threads can see the other's old value: the consumer sleeps on a non-empty
  ring and the producer does not ring: a lost wake-up. `test_spsc_ring` runs 20,000 sleep/wake cycles with a 10 s
  poll timeout and must finish in under 5 s, so one lost wake-up fails the test.
- **The seqlock's fences.** Writer: seq odd; release fence; data words (relaxed atomics); seq even (release).
  Reader: seq (acquire); words; acquire fence; seq again; retry if changed or odd. The data words are atomics, not a
  plain struct, because reading a plain struct while it is written is a data race even if you throw the copy away.
- On x86 acquire and release cost nothing extra (TSO already gives them); seq_cst stores and fences cost a locked
  instruction / `mfence` (~20–40 cycles). Correct code with the weakest sufficient ordering is also correct on ARM,
  where acquire/release are real instructions. I write for the C++ model, not for x86.

### Cache coherence (MESI) and false sharing

- Caches keep each 64-byte line in one of Modified / Exclusive / Shared / Invalid. A core can write a line only
  when it holds it exclusively; writing invalidates every other copy, and the next reader on another core takes a
  miss and a transfer (tens of ns on one die, more across sockets).
- **True sharing** is unavoidable: `tail` written by the producer and read by the consumer must move between cores.
  The ring reduces it: each side keeps a *cached copy* of the other's index and re-reads the shared one only when the
  copy says full / empty, so in a busy stream most operations touch only the thread's own line.
- **False sharing** is two *independent* variables on one line: the producer writing `tail` evicts the consumer's
  `head` even though neither uses the other's data. The ring puts producer fields, consumer fields and read-only
  fields on separate `alignas(64)` lines. Measured (`bench_spsc`): packing them on one line (Align 8) drops
  throughput to 0.37–0.51× (45–73 → ~17–29 M msgs/s). Some CPUs prefetch line pairs, which is why 128 B separation is
  sometimes used; I kept 64 and documented it.

### Race conditions vs data races

- **Data race** (C++ term): two threads access the same memory, at least one writes, no happens-before between them
  → undefined behaviour. ThreadSanitizer finds these. Mine: none reported over 9 test programs and 15 full-pipeline
  runs (`tools/tsan_tests.sh`).
- **Race condition** (logic): the result depends on timing even with no data race. Examples I actually hit:
  - the lockstep stall (B14): a marker acknowledgement consumed on one code path while another waited for it, a
    timing-dependent hang with no data race at all (TSAN cannot see it);
  - free-running results that change with scheduling: under load, 65 orders in flight and the open-order limit
    refuses one. All accesses are properly synchronised; the *outcome* still depends on timing.
- **A crash in my own benchmark**: two threads pushing into one `std::vector` used as poll scratch space, a genuine
  data race, found because it crashed, not by reasoning. The lesson: give each thread its own scratch.
- GCC's TSAN does not model standalone `atomic_thread_fence`, so for the seqlock and doorbell a clean TSAN run means
  nothing; their tests (no torn read ever, no lost wake-up) are the evidence. Know your tool's blind spots.

### Lock-free vs wait-free (and why it matters here)

- **Blocking** (mutex): a thread holding the lock can be descheduled and stall everyone.
- **Lock-free**: some thread always makes progress (typically a CAS retry loop; one thread can starve).
- **Wait-free**: *every* operation finishes in a bounded number of its own steps. The SPSC ring's `try_push` /
  `try_pop` are wait-free: a few loads, one store, no retry loop, because each index has a single writer, so no CAS
  is needed at all. That is the main reason to insist on SPSC topologies: MPMC queues need CAS loops (lock-free at
  best) and suffer ABA and contention.
- Wait-free does not mean "never waits": a *full* ring still makes the producer wait. Waiting is pushed to the
  caller's policy (spin / yield / block), which is a separate decision from the data structure.

### Why each mechanism, in one line each

| mechanism | used for | why this and not something else |
|---|---|---|
| SPSC ring | every pipeline hand-off | one producer and one consumer exist, so no CAS, wait-free, no allocation; a mutex queue was 7–12× slower in `bench_spsc` |
| SeqLock | OMS → strategy position view | the strategy wants the *latest* state, not every state, and the writer must never wait (a reverse ring would form a cycle that can deadlock) |
| eventfd doorbell + fences | Block policy | lets an idle thread sleep in `poll()` with the sockets, no lost wake-up; costs ~30 µs per wake-up here |
| `std::atomic<bool>` abort / stop flag | shutdown and errors | C++17 has no `std::stop_token`; every loop and every wait checks it |
| in-band Stop message | normal shutdown | it travels behind the last data, so every ring is drained in order; no "stop now and lose what's queued" |
| cycle breaker (drain events while the command ring is full) | OMS ⇄ gateway | two bounded queues in a cycle deadlock when both fill; one side must keep consuming |
| single writer for risk + OMS | the compound check-and-reserve | no lock at all on the hot path; the Phase 4 race (atomic check-then-act) cannot happen |
| no mutex anywhere on the data path | – | a descheduled lock holder stalls the pipeline; measured lock cost under contention in Phase 4 was 2–5 µs p99 |

### The measured trade-offs (have these ready)

- **Latency got worse in every multithreaded configuration.** Paced file replay, p50: single 2–17 µs vs block
  136–240 µs. Each thread hand-off is a wake-up (~30 µs under WSL2 with block) or a spin that needs a free core;
  four or five hand-offs sit between packet and order. Over UDP + TCP at 2,000 ticks/s: 51.5 µs single vs 159 µs block.
- **Throughput can get better.** Unpaced: ~195k ticks/s single, ~400k with yield (2 of 3 runs), because stages
  overlap. At 4.3 cores instead of 0.9.
- **Spinning with more threads than cores is the worst case.** 5 threads (6 with the exchange) on 4 vCPUs: spin
  p50 ranged 0.36–9 ms at 1,000 ticks/s: a spinning thread burns the time slice the thread it waits for needs.
  Real deployments spin only on isolated, pinned cores (`isolcpus`, IRQ affinity); on a laptop VM that is not
  available, so I report it rather than pretend.
- **Determinism costs throughput.** Lockstep reproduces the single-threaded results exactly and runs at ~8k ticks/s
  (~25× slower). Free-running is fast but, under load, its results depend on scheduling.
- **Queues tell you who is slow.** High-water 12–880 of 1,024 in paced runs (never full); 1,024 and millions of
  full events only unpaced. Per-thread busy % and queue wait percentiles show which stage is the bottleneck, which
  is the point of measuring the queues as latency stages.

### Likely questions

- *Why not just one thread?* For latency that is the right answer here, and it is the default. Threads buy
  throughput (overlap) and isolation (a slow strategy does not delay packet reading), at the cost of hand-off
  latency, CPU, and determinism.
- *Why five threads and not two?* Two (I/O + everything else) is what I would ship on four cores; five shows every
  hand-off and makes the cost of each visible in the queue stages. The ring and threading code do not change.
- *How do you know it's correct?* Lockstep mode reproduces every output file byte for byte, under every policy,
  with 2-slot rings that force constant backpressure; TSAN on all of it; separate tests for what TSAN cannot see.
- *What's a seqlock's weakness?* Readers can starve if the writer writes constantly (retries); it only works for
  data that can be copied word by word; it gives the latest value, not every value.
- *Why does your ring need a power-of-two capacity?* `index & mask` instead of `%` (no division), and the 64-bit
  counters can wrap without breaking full/empty, because unsigned subtraction stays correct modulo 2^64.
- *What would you change for production?* Pin to isolated cores with the NIC's interrupts elsewhere, kernel-bypass
  receive, two or three threads not five, a bounded-lead mode instead of lockstep, and huge pages for the rings and
  recorders.

## Upgrade Phase 6: many instruments, many clients (concepts to explain)

**What changed, in one breath.** A new `desk` program trades many instruments for many client accounts at once:
an instrument master with numeric ids, per-instrument books and market state, one TWAP strategy + OMS + exchange
session per parent order, positions per (client, instrument), and risk in two layers: a Phase 4 RiskEngine per
(client, instrument) under per-client limits that sum over all the client's instruments. Market data and
strategies can be sharded by instrument across threads; risk stays on one thread. Everything except RELIANCE is
synthetic: say so before anyone asks.

**Draw it like this.** A channel arrow into K boxes "shard k owns instruments (i-1) % K: book, feed state,
parents, OMSs, ledger", each with a two-way arrow to one box "risk thread: AccountRisk (accounts → pairs)".
Then: "positions and books are partitioned by instrument; account limits are not, so the account decision is
made in one place."

### Why per-parent OMS and per-parent exchange session

A schedule strategy measures progress as *filled + working* of its own children. Put two parents on one OMS and
each sees the other's children as its own progress: one under-trades, the other over-trades. So each parent gets
its own OMS (its children are exactly that OMS's orders) and its own exchange session (child ids cannot clash).
Positions per (client, instrument) are kept separately by a ledger fed from the fills the OMSs accepted, and the
risk pair engine keeps a third copy: `check_invariants` compares all three after every run. FIX analogue: the
parent is the client's order to the broker; children are the broker's ClOrdIDs on the exchange.

### Partitioning without breaking risk

- **Per-instrument state is easy to shard**: the book, the market state, the strategies, the child orders, the
  (client, instrument) position all belong to one instrument, so they live on that instrument's shard with no
  sharing at all.
- **Account limits are not per instrument**: Rs X gross across everything a client trades. If two shards each
  checked a local copy of the account total, two orders on different instruments could each see room and together
  break the limit: the classic check-then-act race, across threads.
- **So the decision is centralised**: one risk thread owns all account state; a shard asks and waits (only that
  parent waits; the shard keeps processing packets for its other parents). Because a single thread runs
  check → reserve as one sequence, it is atomic by construction: no lock, no atomic RMW needed.
- **Why atomics alone would not do it**: the check reads gross, long, short, open orders, rate and the pair's own
  limits, and the reservation writes several of them. An `atomic<int64>` per field makes each field consistent,
  not the combination: two threads can both read "room left", both add. You would need a CAS loop over the whole
  account state (a lock in disguise) or a lock. Single ownership avoids both.
- **How it could be partitioned further without losing correctness** (not implemented):
  1. *Shard risk by account*, not by instrument: every order of client c goes to risk shard `c % R`. Each account is
     still decided by exactly one thread, so the limits stay exact. A shard then talks to R risk threads (still SPSC:
     one ring per shard × risk pair).
  2. *Credit allocation*: give each instrument shard a slice of each account's limit (slices sum to the limit) and
     let it decide locally; a slow path moves unused credit between shards. Exact never-exceed, no round trip, at
     the cost of refusing orders when the slice is used up even though the account has room elsewhere.
  3. Both are what large brokers' risk systems do in some form; the trade-off is utilisation of the limit versus
     latency and coordination.

### Per-instrument sequence numbers and recovery

- One multicast channel carries many instruments. A channel sequence gap says *a packet was lost*, not *whose*.
  A per-instrument sequence lets each instrument detect its own loss, so only that instrument stops (marked stale,
  risk refuses it) and asks for a snapshot; the other 499 keep trading. Real feeds do both (e.g. a stream / channel
  sequence plus per-instrument or per-book sequencing, and snapshot channels).
- The snapshot is older than the live updates that arrive while it is in flight, so those are buffered and
  replayed on top; anything the snapshot already contains is dropped. A bounded buffer can overflow, or another loss
  can open a second hole: then a newer snapshot is requested; after N attempts the instrument stays stale until
  someone resets it. Never trade on a book you could not reconstruct.
- Weak spot to admit: a *sparse* instrument only notices a loss at its next update, possibly minutes later. Fixes:
  per-instrument heartbeats, or on any channel gap mark every instrument on that channel "suspect" until its next
  update proves it is in sequence.

### Reproducible synthetic workloads

- Own generator (SplitMix64), integer arithmetic only: `std::uniform_int_distribution` may differ between standard
  libraries (it did matter for bug B7). Same seed → byte-identical workload.
- Loss injection is a pure function of (seed, channel sequence), not a stream of random draws, so the same packets
  are lost whether one thread or three shards read the channel. That is what makes "sharded lockstep == single
  threaded" testable with loss turned on.
- Zipf rates (instrument k gets rate ∝ 1/k): a few hot names and a long sparse tail, like a real market. Sparse
  names underfill their parents: the desk reports it rather than inventing liquidity.

### C++ points

- Dense ids + `vector` indexed by id on the hot path; `unordered_map` only at set-up (symbol → id, (client,
  instrument) → pair). An index is a bounds check and an add; a hash lookup is a hash, a modulo, a pointer chase.
- `unique_ptr<Parent>` because a parent holds an OMS and a gateway that `Execution` refers to by reference: the
  objects must never move; a `vector<Parent>` would move them when it grows.
- `__extension__ typedef unsigned __int128 u128` for exact `a * b >> 64` and `a * b / c` without overflow and
  without `-Wpedantic` noise.
- The reply ring is sized from an invariant (at most one outstanding request per parent), which is what makes
  "the risk thread never blocks" a proof rather than a hope.

### Measured trade-offs and scaling bottlenecks (have these ready)

Numbers from `results/analysis.md` (4-vCPU laptop VM, synthetic instruments, 90 runs):
- **Sharding is a throughput tool.** 3 shards: 1.19–1.49M packets/s vs 0.55–0.84M single-threaded with ≥ 10
  instruments; with 1 instrument it is 13% slower (all the work is on one shard, and every decision crosses two
  rings). You cannot shard a single hot instrument; that limit is structural.
- **It costs tail latency.** Paced at 20k packets/s, p50 goes from 6–10 µs to 8–15 µs, p99 from 74–410 µs to
  0.4–28 ms. The p99 risk-queue wait (2–13 ms) is the risk thread being descheduled, not risk work (a check is
  about a microsecond). Same lesson as Phase 5: more runnable threads than free cores.
- **Bottlenecks, in the order they would bite:**
  1. *One risk thread for every account*: every child order of every shard queues there. Measured: 77–80% busy
     at 500 instruments unpaced.
  2. *Every shard reads the whole channel* and throws away the instruments it does not own: K shards decode K×
     the packets. Fix: a channel (multicast group) per shard, as exchanges partition feeds.
  3. *Fan-out per update*: each update runs every parent on that instrument (2 here); single-threaded throughput
     falls 29% from 100 to 500 instruments as per-instrument state stops fitting in cache.
  4. *Fixed per-instrument memory* (~155 KB with two parents: preallocated book and arena, recovery buffer, OMSs,
     risk pairs). 500 instruments ≈ 76 MB; 5,000 would need the preallocation sized per instrument's activity.
  5. *One outstanding risk request per parent*: a round trip of two ring hops before the next child.
- **Partitioning further without breaking risk** (the answer they want):
  - Shard **risk by account**, not by instrument: all of an account's decisions on one risk thread, so the
    check-and-reserve stays atomic. A shard sends each request to the risk thread that owns the client.
  - Or give each shard a **credit allocation** of each account's limits (e.g. Rs 10 crore of 50 to shard 2); a
    shard checks locally against its allocation and asks the central allocator for more. Correct by construction
    (allocations sum to the limit) at the cost of headroom stranded on idle shards. This is how brokers split
    credit across gateways.
  - What does **not** work: shards each checking a shared atomic total. Check-then-add on an atomic races (two
    shards both see room); `fetch_add` then undo on failure is safe for one total but not for several limits that
    must all hold at once (gross, side, open orders, rate).
- **A finding to volunteer:** with a binding account limit, TWAP re-asks on every update after a refusal: 393,700
  `account_gross` refusals in one run. Cheap per refusal, but a real system backs off and alerts.

## Upgrade Phase 7: more execution algorithms (concepts to explain)

### When to use which (and when not)

| algo | use it when | weak when |
|---|---|---|
| TWAP | no view on volume; you want even, predictable execution; illiquid names where a volume profile is noise | volume is very uneven (you over-trade in quiet periods) |
| VWAP | the benchmark is the day's VWAP (most institutional mandates); a stable intraday volume shape | short or unusual history; on an unusual day (expiry, news) the profile is wrong exactly when it matters |
| POV | you want to scale with the market: trade more when it is busy and less when it is quiet, limiting impact | completion is not guaranteed; volume spikes pull you into bad prices; it needs a deadline rule |
| Iceberg | a large limit order you don't want to show; patient liquidity provision at a price you choose | slices reveal themselves (same size, same price, refreshed right after fills); fills only when the market comes to you |
| Passive | spread capture matters; urgency is low; you can wait | adverse selection (you get filled when the price moves against you); needs a catch-up rule or it underfills |

### The results to quote (6 days, each algo alone, conservative settings)

- TWAP −3.2 bp vs VWAP, VWAP −2.7, POV −1.7 (93.8% complete), passive **+1.3** (92% of it filled by resting
  orders), iceberg −21.4 but **only 61% complete**.
- **Adverse selection.** Passive rests at the bid and, under the trade-through rule, fills only when the price
  falls *through* it, at its own price, which by then is above the market. Resting orders get filled
  when you'd rather they didn't. That is why a 92%-passive algo costs more than TWAP here.
- **Incomplete orders look cheap.** Iceberg's −21 bp counts only what it bought, and it bought only on
  down-moves. Charging the unfilled 39% at the window's last price (implementation shortfall with opportunity cost)
  puts it level with the others. Never compare costs without completion.
- **VWAP is not automatically closer to the volume curve.** With at most 5 earlier days and 5-minute buckets, VWAP's
  historical profile was *further* from the real curve (7.4 pp) than TWAP's flat line (5.1 pp); blending 50% TWAP
  brings it to 6.0. Median and capped profiles help against one freak day, but 6 days cannot show a difference.
- Everything is synthetic depth on one stock over one week, so there is no statistical significance.

### POV details they may probe

- **Definition:** participation r = ours / (market + ours). If the tape doesn't include our trades,
  target = external × r / (1 − r). Say which definition you use; brokers differ.
- **Own-volume feedback:** on a live tape our fills are printed too. If you count them as market volume, your trades
  raise your own target, and the target runs away. Subtract your own fills (`--tape-includes-own 1`, tested).
- **Low volume:** no volume printed means no orders. A minimum child size avoids sending 1-share orders.
- **Deadline:** pure POV can end unfilled. Here urgency picks the rule: keep the rate (low), raise it for the last
  30 minutes (medium), or also force a straight line to the parent (high). Measured: 86.7% / 93.8% / 100%.
- **Look-ahead:** POV uses volume printed so far. With bars stamped at their *opening* time, "09:30" would see the
  volume of 09:30–09:31; `--bar-stamp close` labels a bar when its contents exist.

### Iceberg: broker-side vs native

- **Native** (an exchange feature, e.g. NSE disclosed quantity): one order. The exchange refreshes the visible
  part itself, instantly, under the same order id, and each refresh goes to the back of the queue at that price.
- **Broker-side** (what is built here): our system sends a *new* order after it learns the previous slice
  filled. That means a new id, a new risk check, and one round trip with nothing displayed. We can change the price
  on each refresh, but the exchange sees a series of unrelated orders.
- Rules here: one live slice; replenish only after a *full* fill; amend down uses replace (the engine keeps
  priority on a quantity decrease); a new limit re-prices (loses priority); cancel at window end.
- Weakness: identical slice sizes are easy to detect. Real implementations randomise the size and the delay.

### Passive and queue position

- Bar data has no queue. The honest assumption is that **touching never fills**. The resting order fills only
  when the market trades through its price (`--passive-fill through`), because then every order queued ahead at
  that price must have been filled. The default `at` rule assumes we are first in the queue, which is optimistic.
  The two are within 0.6 bp here, but `through` is the one to defend.
- Re-pricing uses replace; every price change loses time priority. That is the trade-off between chasing the
  market and keeping your place.

### Look-ahead bias (they like this one)

- Three ways it gets in: using today's data to plan today (VWAP profile from today); using a bar's close at its
  open time; and benchmarks leaking into decisions.
- Here: profiles come from whole earlier days, strategies see one tick at a time, benchmarks are computed after
  the day, and there's a test: change everything after 12:00 and every fill before 12:00 must stay identical (all
  five algos).

### C++ design points

- **Strategy pattern**: one abstract `Strategy`, five concrete classes, chosen at run time by a factory (`plan_run`)
  that returns `unique_ptr<Strategy>`. Ownership is explicit: the session owns the strategy, and the pipeline holds
  a reference.
- **Optional hooks with no-op defaults** rather than a second class hierarchy: TWAP/VWAP compile and run
  unchanged. On the hot path they cost one virtual call that returns `false`. A wider interface would
  have forced every strategy to implement order management.
- **Narrow capability interface** (`OrderControl`: cancel, replace, look up). The strategy can't reach the OMS,
  the gateway or risk, so it can't bypass the risk check (replace goes through `check_and_reserve_replace`).
  `Pipeline` implements it.
- **Parameter structs** (`ParentOrder`, `PovParams`, ...): plain value types with defaults, validated once in
  the constructor (fail fast), with no setters on the hot path.
- **Enums + exhaustive `switch`** (urgency, profile method, algo): with `-Wall` the compiler flags a missing case.
- **Integer arithmetic** in paise, shares, bps and ppm. POV rounds down, so it never over-participates.
- **No allocation per tick** in the new strategies: their state is a few integers and the precomputed schedule.
  `vwap_weights` allocates, but once per day at planning time.

## Upgrade Phase 8: transaction cost analysis (concepts to explain)

### Execution quality vs trading profitability (they will ask)

- **Execution quality** asks: given the decision to buy 5,000 shares today, how much did *carrying it out* cost
  compared with a fair reference price? It is measured against benchmarks (arrival price, market VWAP) and
  broken into spread, impact, timing and opportunity cost. It belongs to the execution desk or broker.
- **Profitability** asks: was buying a good idea at all? It depends on where the price goes after the trade
  (alpha), over days or months. It belongs to the portfolio manager.
- They are separate. In my falling-market scenario every algo shows about −67 to −82 bp shortfall: a "saving",
  but only because the price fell while we bought, not because the execution was good. In the rising
  scenario everyone pays about +50 to +90 bp. A good execution can sit inside a losing trade, and the reverse.
- So a fair comparison is *paired*: same days, same parent, strategy minus TWAP. The market move cancels out of
  the difference and what is left is the execution.

### Implementation shortfall, and why unfilled shares must be charged

`IS = Σ q (fill − arrival) + (parent − filled) (last − arrival)`, over parent × arrival, sign flipped for sells.
The second term is the opportunity cost. Without it, an algo that does not trade looks free. My iceberg on the
rising synthetic days filled only 27%. Its cost vs VWAP on what it did fill was −75 bp, which looks
brilliant, but its shortfall including unfilled shares was +87 bp, the worst of the five. A benchmark that
ignores unfilled quantity can be gamed by not trading.

### Benchmarks: which one, and how each can mislead

- **Arrival price** (decision-time mid): the true cost of the decision, but noisy, dominated by the day's drift.
- **Market VWAP**: low noise and what VWAP algos target, but partly made of our own trades at size, and it can be
  beaten by simply trading less when price moves against you. Mine is a bar approximation (closes weighted by
  volume); there are no trade-level data.
- **Spread cost**: each fill vs the mid when its order was *decided*. Crossing pays half the spread, a passive
  fill earns it. Measured at the fill's own tick, passive fills look aggressive: they happen on the bar the
  price trades down through them. That is adverse selection, and my first version got it wrong this way.

### Statistics without fooling yourself

- **Paired** differences per day (strategy − TWAP) remove the shared market move.
- **Bootstrap CI**: resample the days, recompute the mean, take the 2.5–97.5% quantiles. No normality assumed.
- **Sign-flip permutation test**: if the strategies were equivalent, each day's difference would be equally
  likely to be + or −. Enumerate all 2^n sign patterns; p is the fraction whose |mean| is at least the observed
  one. Exact and assumption-light.
- **Multiple comparisons**: 4 strategies × 2 metrics = 8 tests; Holm controls the family-wise error.
- **Power**: with 6 days the smallest possible p is 2/64 = 0.031, which can never pass Holm over 8 tests. So on
  the real data **no strategy difference is statistically supported**, and I say so. The 30-day bootstrap
  scenario gives small p-values, but its days are resampled from the same 7, so they overstate independence.
- The one difference that is consistent everywhere (passive ~ +3 to +5 bp vs TWAP under the conservative
  trade-through fill rule) is a property of the fill model. Change the model and the number moves:
  1-bar latency brings it to +1.6 bp.

### Walk-forward and look-ahead

Every calibrated parameter (VWAP profile, POV rate) is built only from days before the one traded. Two checks:
the Python recomputes each day's schedule and rate from earlier days and compares them with what the C++ used;
and the C++ run with the last day removed must reproduce every earlier day exactly. Look-ahead bias is the most
common way a backtest lies.

### Models vs reality (be upfront)

Quotes, depth, impact, latency, queue position and fees are assumptions, each a flag, each in the summary.
Real NSE behaviour differs: real spreads and depth vary; impact is concave (roughly square-root in size), not
linear per bar; real queue position depends on who was ahead of you. The value here is the *sensitivity*: I
rerun with one model changed (latency 1 bar, impact ×10, touch never / always, range-based spread, a large
parent) and show which conclusions survive. For example, impact ×10 moves POV +9.5 bp vs TWAP, because it takes
more of its quantity in bursts with the volume.

### Risk limits show up in TCA too

A 200,000-share parent (about ₹26 crore) under the default limits completed only about 39%: the gross-exposure
limit (₹10 crore) rejected children, and as the price fell the ₹10 lakh loss limit tripped the kill switch. That is the
risk engine doing its job, and the reason a TCA report shows rejections next to costs.

### C++ / Python design points

- **Decorator** (`DelayedGateway`): latency added without touching the pipeline or the exchange; delay 0 is a
  pass-through, so the default path is unchanged.
- **Deterministic randomness**: touch fills use a hash of (sequence, price, side), not an RNG. The result
  doesn't depend on call order, and replays are identical.
- **Integer money, 128-bit intermediate** for the impact product, plus a cap; models never touch the risk numbers.
- **Independent reconciliation**: Python recomputes from raw logs and fails loudly. Tampering with one schedule
  line, one rate or one fill price is caught (I checked by doing it).

## Upgrade Phase 9: performance engineering (concepts to explain)

Full write-up with every number: [PERFORMANCE.md](PERFORMANCE.md).

### The method (say this first)

1. **Define the boundary** before measuring: tick-to-trade here is "pipeline entry or packet read → order
   send returned", only ticks that send an order. Different boundaries give different numbers for the same code.
2. **Profile, don't guess**: perf stat (cycles, IPC, branch/cache misses, context switches), perf record (where the
   cycles are), strace -c (which system calls, how many fail), `time -v` (RSS, faults, switches).
3. **One hypothesis per change**, measured end to end, *paired* against the previous build (alternate the two
   binaries so machine noise cancels). Keep the change only if the system number moves.
4. **Check the benchmark's input**: my level-reuse change was 39% faster in the micro-benchmark and slower on the
   recorded data, because the benchmark's prices moved 0/±1 tick and the real ones a median 8 ticks. A
   micro-benchmark is only as good as its input distribution.
5. Report p50 *and* p99 (a change can win the median and lose the tail: that one did, +290 ns p99), and say
   how many samples a percentile rests on (p99.9 of 4,875 samples is ~5 samples).

### What the numbers taught

- **System calls are the microseconds; code is the nanoseconds.** Codec ~25 ns, feed handler ~5 ns, strategy ~8
  ns, OMS update ~70 ns, synthetic book refresh ~600 ns; one `write()` ~1 µs, one loopback TCP `send()` 8–30 µs.
- **Journal**: same durability (page cache, survives a process crash) without the system call: a `MAP_SHARED`
  file mapping, preallocated with `posix_fallocate` (so a full disk is an error, not a `SIGBUS`), pages touched
  in advance (no page fault on the path). 1.0 µs → 0.2 µs per record; tick-to-trade with the journal 2.3 → 1.0 µs.
  This is the idea behind mmap-based journals in trading systems. Durability beyond that needs `msync`/`fdatasync`
  (milliseconds on this disk): group commit or replication, not per-record flushes.
- **Sleeping costs more than the sleep**: after a `nanosleep` or a blocking `poll`, every stage is 2–5× slower
  (cold caches and branch predictors, idle core, VM exits on WSL2). Spinning halves tick-to-trade but burns a
  core. Real systems dedicate isolated cores (`isolcpus`, `nohz_full`) to spinning threads.
- **More threads ≠ lower latency**: on 4 vCPUs, five spinning threads produce thousands of involuntary context
  switches and millisecond tails; one thread is best here (Phase 5 measurement, now with switch counts).
- **Compiler**: `-O0` is 4–10× slower; inlining is worth 3–4× on the book code (small functions: map, slots,
  accessors); beyond `-O1` the end-to-end differences were inside the noise. LTO halved the codec (cross-TU
  inlining) without an end-to-end gain. All seven builds produced identical fills (correctness first).
- **Nagle / TCP_NODELAY**: Nagle holds a small segment only while an earlier one is unacknowledged. Orders are
  far apart and loopback ACKs come back in microseconds, so no effect here; on a real network the exchange's
  back-to-back ACK and FILL could meet the peer's delayed ACK (up to 40 ms on Linux). Set NODELAY anyway.
- **poll vs epoll**: `poll` is O(watched descriptors) per call; at 2–4 descriptors that is nothing. `epoll` wins
  with hundreds (an exchange gateway with many sessions).
- **Affinity**: pinning a single busy thread on an idle machine changed nothing (0 migrations either way); it
  matters with several threads and dedicated cores.

### C++ points

- `asm volatile("" : : "r,m"(v) : "memory")`: an empty instruction the compiler must assume reads `v` and
  memory, so benchmarked work cannot be deleted or hoisted. Same idea as Google Benchmark's `DoNotOptimize`.
- **Packed structs and references**: `Tick` is `#pragma pack(1)` (wire format). `std::max(a, t.seq)` binds a
  `const uint64_t&` to a misaligned field: undefined behaviour that x86 hides. UBSan found two; the fix is to copy
  the field into a local first.
- **Sanitizers are separate builds**: ASan/UBSan and TSan cannot be combined, are 2–10× slower and change the
  memory layout, so they prove correctness and never produce timings.
- **RAII for OS resources**: the journal owns the descriptor and the mapping; the destructor unmaps, cuts the
  file to its records and closes. A crash skips the destructor, which the format is designed for (zero tail is
  not torn, CRC written last).
- Branch prediction: the rejected change doubled branch misses. Replacing an always-taken path (erase, insert)
  with a data-dependent one (reuse or insert) can cost more than the work it saves.

### Kernel bypass (if asked)

DPDK, Onload/ef_vi and AF_XDP move packet I/O to user space: the application polls the NIC's ring directly, so
there is no system call, no interrupt or wake-up, and no copy through the socket layer. It removes exactly the
microseconds measured here (send 8–30 µs, receive and wake-up). It needs a supported NIC, hugepages and
dedicated cores on bare metal; WSL2 has none of these, so it is listed as future work, not attempted.
