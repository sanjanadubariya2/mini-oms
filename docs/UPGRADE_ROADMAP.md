# Upgrade roadmap

Findings from the Phase 0 audit (commit `21df30e`), and the plan they feed into. Line numbers refer to that commit.
**Phase 0 changed no C++ code**: every bug below is still present and is assigned to the phase that will fix it.

## 1. Bugs

How each finding was verified: **R** = reproduced at run time, **C** = confirmed by reading the code (trigger traced
step by step), **P** = plausible, not demonstrated.

| id | where | problem | trigger | impact | how verified | fix in |
|---|---|---|---|---|---|---|
| B1 | `pipeline.cpp:122` | `gateway_->on_market_tick(t)` runs **before** `FeedHandler` validates the tick | a crossed/zero-price or stale tick, e.g. `ask = 0` | in-process `ExchangeSim` takes the bad price; with `ask = 0` every resting buy limit "crosses" and fills | C (latent: CSV ticks are clean and algos use market orders only) | **fixed in Phase 1**: `ExchangeSim` and `MatchingEngine` ignore stale seqs and bad prices; tests `exchange_sim`, `matching_engine` |
| B2 | `exchange_sim.cpp:24-41` | duplicate `cl_ord_id` (and id 0) accepted | two `NewOrder` with the same id | both ACKed and filled; cancel-by-id would be ambiguous | C | **fixed in Phase 1 (book mode)**: REJECT `DuplicateId` per session per trading day; test `matching_engine`. The touch regression mode keeps the old behaviour on purpose (byte-identical baseline) |
| B3 | `risk.cpp:33-36` | notional of a limit order is priced at `limit_px`, but a marketable limit fills at the touch; no price band | sell limit at Rs 0.01 for 1,000 sh | notional check passes at Rs 10, while the order executes at about Rs 1,250 a share | C | **fixed in Phase 4**: a sell limit is valued at max(limit, bid), and the price collar refuses it outright (test `risk`: `price_collar_and_b3`) |
| B4 | `tcp_gateway.cpp:11-13`, `execution.cpp:7` | `send_order` throws when the connection is closed or `send` fails. The OMS has already registered the order as NEW | exchange closes a session mid-day | exception unwinds through `MdReceiver::run`, ending the run with OMS state inconsistent | C | **fixed in Phase 3 (session mode)**: a failed send marks the link Down; nothing throws, live orders go UNCERTAIN and are reconciled after reconnecting (tests `session_recovery`, `journal`). The anonymous (pre-Phase 3) mode keeps the old behaviour |
| B5 | `tcp.cpp:110-117` | `send_all` blocks in `poll(…, 5000)` on `EAGAIN`; a `poll` interrupted by a signal (`EINTR`) is treated as a timeout | a client that stops reading its socket | the single-threaded exchange stalls every session and the UDP feed for up to 5 s per flush | C | **fixed in Phase 3**: `BufferedConn` on both ends never blocks; unsent bytes wait for POLLOUT; a peer whose queue passes `max_queued` is dropped (test `session_recovery`: scripted EINTR / EAGAIN / short writes / slow consumer) |
| B6 | `exchange_main.cpp:139` | linger loop exits as soon as `sessions() == 0`, even though more sessions (later days) are still to come | `--rate 0` (full speed) | `mini_oms` fails with "connect …:31001: Connection refused" | **R** (1 of 3 full-speed runs) | **fixed in Phase 3**: the exchange leaves the linger loop only after 0.5 s with no order session and no recovery client. 10 of 10 full-speed runs succeeded (`results/phase3/net/b6_rate0`); that is evidence, not proof, since the race is timing-dependent |
| B7 | `md_publisher.cpp:8-20` | one RNG shared by both lines; a draw is consumed only when `drop_prob > 0` | `--drop-a 0.05 --seed 1` vs `--drop-a 0.05 --drop-b 0.05 --seed 1` | line A's loss pattern depends on line B's setting. `uniform_real_distribution` also differs between standard libraries | C | Phase 4 |
| B8 | `feed_arbiter.cpp:15-37` | no sanity window on sequence numbers; hold timer restarted on in-order delivery (`:25`) | one stray valid packet with seq = next + 2,000 | the genuine packet with that seq is later dropped as a duplicate. The "10 ms" hold is not a hard bound: a hole that is partly filled waits again | C | **fixed in Phase 3**: seqs more than `max_ahead` (1,000,000) ahead are dropped and counted; the wait is measured from each held tick's arrival (tests `md_recovery`) |
| B9 | README / INTERVIEW | "order round trip" described as send → ACK, and "strategy" as excluding `OMS::view` | – | wrong interpretation of measured numbers | C | **fixed in Phase 0 (docs)** |
| B10 | README / INTERVIEW | outdated measurements: A/B loss "~3", 2k/s late "0.2%", 500/s "identical", round trip "~40 µs" | – | wrong claims | R | **fixed in Phase 0 (docs)** |

Plausible, not demonstrated:

| id | where | issue |
|---|---|---|
| P1 | `session.cpp` `end_day` → `settle(2000)` | runs inside the UDP callback. If an order is unanswered at day end, the receive loop blocks up to 2 s and the socket buffer can overflow at high rates |
| P2 | `tcp.cpp` `accept` | `EMFILE` (out of file descriptors) throws out of `OrderServer::poll` and ends the exchange |
| P3 | `order_server.cpp` `handle_readable` | orders read after the peer closed are still matched; their reports are dropped and stats undercount |
| P4 | `int64` arithmetic | no overflow checks in `parse_price` (`rupees*100`), risk `px*qty`, `FeedHandler::cum_notional`. Unreachable with this data (≤ 2.5e8 paise per fill) but unchecked. **Risk part fixed in Phase 4** (every product and sum checked, `Overflow` refusal); `parse_price` and `cum_notional` still open |
| P5 | `strategy.cpp` | no end-of-window urgency: if ticks are missing late in the window, the remainder is left unfilled (reported as filled X/5000) |

Modelling issue (confirmed, not a code bug): **bar timestamps are bar-open times, but the tick carries the bar's close**
(e.g. the 09:15 bar has high ≠ low and close ≠ open). Every decision stamped `t` uses the price known at `t + 1 min`.
This applies equally to both algos and to the benchmarks, so comparisons are unaffected; absolute timings are labelled 1 minute early.

## 2. Technical debt and missing functionality

**Exchange model** (Phase 1 addressed the first three points in `--fill-model book`; they remain true of the `touch` regression mode):
- Unlimited liquidity: every order fills in full at the touch. There's no depth, no queue position and no partial fills.
- `ExchangeSim::resting_` is a `std::vector` scanned on every tick (O(n)). It has no id index and no cancel.
- One `ExchangeSim` per TCP session: sessions never trade with each other or share a book.
- `Tick` carries no bid/ask sizes, so any depth has to be synthetic.

**Protocol and order model** (Phases 1–2):
- Execution reports: ~~no CANCELLED~~ (Phase 1 added CANCELLED with a reason, incl. `Expired`); ~~no cancel-reject~~ (Phase 2: CANCEL_REJECT, REPLACED, exch order id, exec id, cum qty).
- `ExecReport` / `ExecReportMsg`: Phase 1 added `leaves_qty` and a reason code. Still no `cum_qty`, exchange order id, exec id or event sequence number.
- Messages: ~~no cancel or replace request~~ (Phase 2, protocol v3); ~~no logon, heartbeat~~ (Phase 3, protocol v4: logon, heartbeat, status request, replay by exec id). There is still no per-message sequence number: replay is keyed on exec ids. Time-in-force was added in Phase 1 (DAY/IOC/FOK).
- Order state: ~~Phase 1 added CANCELLED; no client cancel on the wire~~ Phase 2 added the full lifecycle (PENDING_NEW … UNCERTAIN, see architecture.md §5) with cancel/replace end to end.
  Market and IOC remainders are cancelled by the exchange, so they no longer stay open.
- Error handling: ~~the gateway throws instead of reporting a disconnect, and the exchange has blocking sends (B4–B6)~~ (Phase 3).

**Risk** (Phase 3): no price band; notional uses the limit price (B3); the kill switch can't cancel resting orders; no order-rate throttle.

**Feed** (Phase 4): `FeedArbiter` holds packets in a `std::map` (allocates while recovering a gap); B7. ~~B8; no retransmission or snapshot recovery~~ (Phase 3).

**Build / tooling**:
- No sanitizer build option (ASan/UBSan), no `-Werror` in CI, no CI at all.
- No micro-benchmark target: the only timing is `--latency`.
- `tools/analyze.py` overwrote `results/analysis.md`, so hand-recorded measurements were lost (fixed in Phase 0: a preserved section).

**Tests**:
- ~~No test drives cancel-on-disconnect with a resting order and checks it is gone.~~ (Phase 1 `tcp`, Phase 3 `session_recovery`)
- No test for the full-speed race (B6).
- No fuzz test of `StreamDecoder` beyond the hand-written corrupt cases.

## 3. Phases

| phase | scope | status |
|---|---|---|
| 0 | Audit, verified baseline, documentation | **done** (this audit) |
| 1 | **Deterministic limit order book and matching engine**: price-time priority, market/limit, multi-level sweeps, partial fills, cancel by id, time-in-force, synthetic depth model, original fill model kept as a regression mode; fixes B1, B2 | **done** (2026-12-19), see IMPLEMENTATION_PROGRESS.md |
| 2 | **Order lifecycle** (as assigned): nine OMS states, cancel/replace/cancel-reject on the wire (protocol v3), client / exchange order ids and exec ids, cum/leaves, duplicate-report detection, reservations kept while requests are pending, replace priority rules in the book, risk check on replace, UNCERTAIN on disconnect (partly mitigates B4) | **done** (2026-12-19), see IMPLEMENTATION_PROGRESS.md |
| 3 | **Market-data and order-session recovery** (as assigned, replaces the proposals below where they overlap): multicast option, gap detection with TCP retransmission and snapshot recovery, stale-data marking; logon/heartbeat, partial I/O and EINTR/EAGAIN handling, bounded reconnect, exchange-side dedup, reconciliation, journal + restart replay; fixes B4, B5, B6 and the arbiter issues in B8 | **done** (2026-12-19), see IMPLEMENTATION_PROGRESS.md |
| 4 (assigned) | **Pre-trade risk** (as assigned, replaces proposal 3'): child / notional / parent / long / short / gross / open-order / rate limits, price collar, stale data, loss and drawdown kill switch persisted with manual reset, atomic check-and-reserve, reservations through the lifecycle, reason codes and decision log, `ConcurrentRiskEngine`; fixes B3, the risk part of P4, and B13 | **done** (2026-12-19), see IMPLEMENTATION_PROGRESS.md. Not done from 3': cancel-all on kill switch |
| 4' | *Proposed (renumber when assigned):* feed robustness: per-line RNG (B7) and an allocation-free pending buffer. The sequence window, hold bound and snapshot recovery moved into Phase 3 | proposed |
| 5 (assigned) | **Optional multithreaded pipeline** (as assigned): five threads (md receive, feed + arbitration, strategy, risk + OMS, gateway) over bounded wait-free SPSC rings, SeqLock feedback, eventfd doorbells, spin / yield / block wait policies, optional pinning, in-band shutdown and error propagation, lockstep mode, queue / thread metrics, ThreadSanitizer run; single-threaded mode kept as the default and baseline | **done** (2026-12-19), see IMPLEMENTATION_PROGRESS.md. Measured: higher throughput possible (yield, ~2×), higher latency in every configuration on this 4-vCPU machine |
| 6 (assigned) | **Multiple instruments, client accounts and simultaneous parent orders** (as assigned, replaces the earlier proposal 6, now 7'): instrument master, per-instrument books and market state, protocol v2 with per-instrument sequences and symbol-specific snapshot recovery, per-instrument subscriptions, parent/child relationships with an independent strategy + OMS per parent, client accounts, per (client, instrument) positions, account-level limits across instruments (atomic, central), sharding by instrument with a central risk thread, reproducible synthetic workloads, scaling benchmark 1–500 instruments | **done** (2026-12-20), see IMPLEMENTATION_PROGRESS.md |
| 7 (assigned) | **More execution algorithms** (covers the earlier proposal 7'): POV, broker-side iceberg, passive limit execution with urgency; strategy configuration (window, parent, urgency, max child, per-algo parameters); VWAP median / capped / blended profiles over longer lookbacks; look-ahead guards (bar-close stamps, test); conservative trade-through fill rule; comparison of all five | **done** (2026-12-20), see IMPLEMENTATION_PROGRESS.md |
| 8 (assigned) | **Transaction cost analysis and backtesting**: reproducible pipeline for all five algos (`tools/tca.py`); configurable spread, liquidity, partial-fill, order-latency, fee, impact and queue models; synthetic rising / falling / sideways / high-volatility / low-liquidity / volume-spike / bootstrap scenarios; walk-forward calibration; paired statistics with bootstrap CIs, permutation tests and Holm; independent reconciliation against the C++ logs; charts | **done** (2026-12-20), see IMPLEMENTATION_PROGRESS.md |
| 9 (assigned) | **Performance engineering**: profiled with perf (user-space hardware counters), strace and `time`; investigated optimization levels, inlining, affinity, wait policies and context switches, Nagle, poll vs epoll, blocking vs nonblocking, logging, throughput vs load; journal moved from `write()` per record to a shared file mapping; `--pace-wait spin` / `--rx-wait spin`; ASan + UBSan build (found and fixed 5 misaligned packed-field references: 3 in the library, 2 in tests); three changes measured and rejected. DPDK / kernel bypass documented as future work (no NIC in WSL2) | **done** (2026-12-20), see [PERFORMANCE.md](PERFORMANCE.md) and IMPLEMENTATION_PROGRESS.md |
| final (assigned) | **Integration, validation and documentation**: day-end OMS / risk / parent / peak-exposure invariants in every `mini_oms` pipeline (exit status 3 on a failure, stdout unchanged otherwise); cross-process reconciliation of two-process runs (`tools/check_two_process.py`); `tools/final_validation.sh` (regression, integration, risk, 12 network failure-injection scenarios, concurrency, desk stress to 500 instruments, sanitizers, Release benchmarks); `tools/demo.sh`; topic docs and the interview guide; B20 investigated | **done** (2026-12-21), see IMPLEMENTATION_PROGRESS.md |

Later phases are proposals only. Each phase is scoped when it is assigned, and each must re-run
`tools/run_baseline.sh` and compare against [BASELINE.md](BASELINE.md).

### Constraints Phase 1 must respect (from this audit)

- **Keep the regression mode.** The current touch-fill model must remain selectable and must reproduce
  `results/baseline/deterministic/SHA256SUMS` byte for byte.
- **Keep OMS invariants with partial fills.** Any unfilled remainder of an IOC/market order must be reported (CANCELLED/EXPIRED
  with leaves 0), otherwise `open_*_qty` never drops and both the risk check and the schedule stall.
- **Keep determinism.** Synthetic depth must be a pure function of (tick, configuration). There must be no wall-clock input and no
  unseeded randomness, and the matching order must be stable.
- **Keep the hot path allocation-free.** `test_hot_path` must still pass, so book containers need preallocation or pooling.
- **Label synthetic depth as synthetic.** The data has no order book; any depth is a model.

### Found and fixed during Phase 3

| id | where | problem | how found | fix |
|---|---|---|---|---|
| B11 | `order_server.cpp` (new code) | a duplicate-ClOrdID REJECT was written before the original order's queued ACK/FILL, so the OMS saw REJECT first and rejected the live order | `test_session_recovery` (first run) | flush the session's queued reports before the duplicate reject |
| B12 | `md_recovery.cpp` (new code) | livelock: a hole the server could not fill (not yet published, or a snapshot older than the hole) went Retransmit → refused → Snapshot (too old) → Live → same hole again, about 9,000 requests/s | `bench_recovery` hung at 99% CPU | a snapshot older than the last missing seq is refused → Stale, retried at `snapshot_retry_ns`; regression test `test_unfillable_hole_does_not_loop` |

### Found and fixed during Phase 4

| id | where | problem | how found | fix |
|---|---|---|---|---|
| B13 | `session.cpp` (Phase 3 code) | intents held back while the order link was down or reconciling were reported as "risk rejects" (`intents − passes`): 25–26 a day in the fault-injection runs, while risk refused nothing | the Phase 4 risk log of a fault-injection run showed only passes | `Pipeline` counts `risk_refusals()` and `held_intents()` separately; the day line reports both |
| – | `main.cpp` (new code) | `--reset-kill-switch ""` was taken as "option not given" and started a full trading run | the Phase 4 CLI checks | an empty or blank reason is an error (exit 1) |

### Found and fixed during Phase 5

| id | where | problem | how found | fix |
|---|---|---|---|---|
| B14 | `threaded_session.cpp` (new code) | lockstep stalled forever under yield (block recovered only through its 100 ms timeouts): the day-end settle consumed the gateway's MarkerAck, and the OMS loop looked for it only after its own pump found work | `test_threaded` hung; real data reproduced it (lockstep yield > 60 s, spin 0.2 s) | the marker flag is checked on every loop pass; lockstep block 1.35 → 0.52 s |
| B15 | `main.cpp` / `threaded_session.cpp` (new code) | multithreaded two-process runs lost the first ~666 ticks: with `--latency` the constructor zeroed ~120 MB of recorders before the UDP sockets were bound, longer than the 0.5 s the script waits before starting the exchange (cause inferred: kernel receive-buffer drops were 0) | Phase 5 network runs | `open_network` binds before "waiting" is printed; recorders allocated at thread start, per stage mask; 0 lost in 48 runs |
| – | `main.cpp` (new code) | the recorder held 2 samples per tick, but ring 4 carries ~2.3 messages per tick: 438 samples dropped in a paced run | the dropped-sample line in a measurement run | 3 per tick; markers (lockstep bookkeeping) are not recorded as queue samples |
| – | `latency.h` (Phase 0 code) | every recorder pre-faulted every stage: +16 ms start-up for the single-threaded `--latency` run once Phase 5 added 8 stages | paired wall-time check against Phase 4 | `StageMask`: each recorder touches only the stages it records |

### Found and fixed during Phase 6

| id | where | what | found by | fix |
|---|---|---|---|---|
| B16 | `multi_md.cpp` (new code) | a second loss on an instrument while it was recovering left a hole in the replay buffer; the replay stopped at the hole and the instrument went LIVE with the rest of the buffer silently dropped (then recovered again on its next update, counting the dropped updates as a second gap) | a 100-instrument desk run with loss: 428 symbol gaps for 412 lost packets | a hole during recovery marks the snapshot as unable to join (like an overflow): a newer snapshot is requested; the replay throws if the buffer is ever not contiguous; test `multi_md`: loss during recovery |

### Found and fixed during Phase 7

| id | where | what | found by | fix |
|---|---|---|---|---|
| B17 | `session.cpp` `print_algo_results` (pre-existing, latent) | `(algos[i] == Algo::Twap ? twap : vwap) = i` treated every non-TWAP algo as the VWAP: with a third algo, the TWAP-vs-VWAP line would have compared TWAP with whatever came last | reading it while adding algos | only TWAP and VWAP are assigned; the others go to the new comparison table |
| B19 | `tests/test_desk.cpp` (Phase 6, my test) | `test_free_running_sharded_is_consistent` required every parent to complete; free-running sharded results depend on timing (a parent whose decision is in flight when its window ends underfills, as §17 says), so it failed intermittently: 2 of 20 runs of the committed Phase 6 build, 3 of 20 of this one | the Phase 7 regression run (RelWithDebInfo) | it now checks never-over-parent, the invariants and some progress; completion stays required in lockstep, where it is deterministic. Also learned: unpaced, a free-running sharded desk can complete well under half its parents' quantity when the risk thread is descheduled (the shards run through the day's packets while decisions wait): seen in 3 of 40 runs. A real feed is paced; an unpaced free-running completion figure means nothing |
| B20 | `--threads mt` free running (Phase 5) / `tests/test_threaded.cpp` `test_free_running_touch_matches_single_threaded` | intermittently a whole day's orders get no reports: on the failing day all 33 orders were sent, 0 filled, 33 unanswered at day end (single-threaded: 33 orders, 4,000 filled). Lockstep runs are unaffected | free-running touch-model comparison, any wait policy not yet isolated; the Phase 8 regression run (RelWithDebInfo) | an intermittent failure of a regression gate; in a real run, a day with no fills reported as unsettled orders (never silently wrong: the counts show it) | **R**: committed HEAD `98d92d5` failed 7 of 20 runs, the Phase 8 tree 1 of 20 (interleaved, same machine); earlier phases' regression runs passed. Not caused by Phase 8. The test now prints which field differs | **fixed in the final phase**: not a lost wake-up but an ABA problem. `QueuedGateway::wait_for_reports` treated `link.done[slot] == sent_` as "nothing more can come"; the slot is reused every day and `done` was reset only when the gateway thread applied the next day's Open, so a gateway thread lagging under load still showed yesterday's final count, which equals today's sent count on identical days. Today's settle ended at once and its reports were dropped as late (instrumented: every late event was a report for a closed slot of the right generation). `link.done` now carries the generation (`done_word`). Stress under load (4 copies on 4 vCPUs): 259 of 600 runs differed before, 0 of 600 after; deterministic test `settle_ignores_another_days_done_count` fails against the old comparison |
| B18 | `session.cpp` partial-fill line (pre-existing wording) | "N orders ran out of book liquidity ... IOC remainder ... re-sent by the schedule" was printed for any exchange cancel, including a strategy's own cancels (re-pricing, window end) | the first iceberg / passive run | a separate line for Phase 7 algos that says what the cancels can be |

Not a bug but easy to misread: `late fills` counts orders filled on a later tick than they were sent. For market
orders that is latency; for resting orders (iceberg, passive) it is expected and says nothing about latency.

### Open after Phase 8

- Impact is linear in a bar's net taking flow with geometric decay. Real impact is concave in size (roughly square
  root) with a permanent part; none of it is calibrated to NSE data.
- The touch-fill probability is a fixed number, not a queue model. No order-book data means no volume ahead of us,
  so passive results stay model-bound.
- Order latency is in whole bars (one minute), much coarser than real network latency. It models a slow
  decision path, not a network.
- Fees are an illustrative schedule in Python, not applied in the C++ P&L or risk.
- Statistics: 6 comparable observed days give no power (smallest possible p 0.031 against 8 comparisons). The
  bootstrap scenario's days are resampled from the same 7, so its p-values overstate independence.
- The market VWAP benchmark is bar-based (closes × volume); no trade-level data.

### Open after Phase 7

- No native (exchange-held) iceberg in the simulated exchange, and no randomised slice size or delay in the
  broker-side one.
- Phase 7 algos run single-threaded only (`--threads mt` refuses them): their order management needs the OMS's thread.
- Over two processes (UDP + TCP) the Phase 7 algos use the same cancel / replace protocol as Phase 2; see
  IMPLEMENTATION_PROGRESS.md for what was run.
- Passive fills have no queue-position estimate beyond "trade-through only", and no volume-at-price model; the
  synthetic depth still decides everything (§13).
- POV follows printed volume with a one-bar lag and has no volume forecast; its scale depends on the day's
  total volume, which it can't know in advance.
- After a risk refusal a strategy asks again on the next tick (the Phase 6 refusal storm applies here too).
- Six comparable days of one stock: no statistically meaningful ranking of the algos.

### Open after Phase 6

- The desk's network path: market data v2 and per-instrument recovery are in-process (simulated); the exchange
  program and the TCP order path still serve one instrument.
- A sparse instrument detects a loss only at its next update; no per-instrument heartbeat, no "suspect on channel
  gap".
- Every shard reads the whole channel (one shared multicast group); a channel per partition is not modelled.
- Account exposure uses each pair's last risk-event mark; no periodic re-mark of all positions.
- One risk thread for all accounts; sharding risk by account, or credit allocation, is described (INTERVIEW.md)
  but not implemented.
- Self-trade prevention is per exchange session, i.e. per parent: two parents of one client on opposite sides of
  one instrument could trade with each other if both rested limit orders (TWAP here sends market orders only).
- The desk runs one trading day; multi-day handling stays in `mini_oms`.

### Open after Phase 5

- Free-running `--threads mt` results depend on scheduling under load (open-order limit, late view of IOC
  cancels). Lockstep is exact but slow; nothing in between is implemented (e.g. a bounded lead: the feed waits only
  when more than N ticks are unfinished).
- The OMS inbox (`GatewayPort`) can grow past its 1,024 reserved events while ring 4 is full: an allocation in a
  rare path, not bounded.
- No allocation-counting test for the threaded path (`hot_path` covers the single-threaded one).
- Five threads on four vCPUs: the measurements cannot show what the design does on dedicated, isolated cores.
