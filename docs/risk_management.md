# Risk management

The pre-trade risk engine (`risk.h`, one account), the account layer across instruments (`account_risk.h`, the
`desk`), and how they stop over-execution. These are **simulated broker-style controls**: they follow common
practice but are not any exchange's, broker's or regulator's rule set, and nothing here is certified.
Design detail: [architecture.md §15](architecture.md#15-pre-trade-risk-upgrade-phase-4) and §17.

```
Strategy ──intent──> RiskEngine::check_and_reserve ──Pass + reservation id──> Execution ──> OMS ──> gateway
                        ^   every limit, then the reservation, in ONE call                │
                        └──── sync(reservation, the OMS's view of the order) after every report
```

## 1. Controls, in the order they are checked (the first failure is the reason code)

| # | check | reason code |
|---|---|---|
| 1 | kill switch tripped, or tripping now (total P&L ≤ −max_loss, drawdown ≥ max) | `KillSwitch` |
| 2 | qty > 0; a limit order has a price | `InvalidOrder` |
| 3 | market data: not stale (feed flag, or older than `max_md_age_ns`), two-sided, bid < ask, a last trade | `StaleMarketData`, `NoMarket`, `CrossedMarket` |
| 4 | child quantity (fat finger) | `OrderQtyTooLarge` |
| 5 | price collar: \|px − last\| × 10,000 ≤ collar_bps × last (px = the limit, or the touch for a market order) | `PriceCollar` |
| 6 | order notional at the valuation price | `NotionalTooLarge` |
| 7 | parent: registered, same side, filled + working + this child ≤ parent qty | `ParentUnknown`, `ParentSideMismatch`, `ParentQtyExceeded` |
| 8 | worst case if every working order on this side fills: position + working buys + qty ≤ max_long (sells likewise) | `LongLimit`, `ShortLimit` |
| 9 | gross: \|position\| × last + working notional both sides + this order ≤ max_gross | `GrossExposure` |
| 10 | live orders (pending and uncertain included) < max | `OpenOrderLimit` |
| 11 | approvals in the last second of **market** time < max (so replay stays deterministic) | `RateLimit` |
| – | any 64-bit overflow on the way (`__builtin_*_overflow`) | `Overflow`: refused, never wrapped |

Valuation price: a market order at the touch; a buy limit at its limit; a sell limit at max(limit, bid); a pending
replace at max(old, new). Never blocked: cancels, a replace that adds neither quantity nor notional, and the side
that *reduces* the position is judged only by the side it increases.

**Limits in `mini_oms`** (`algo_limits`, per pipeline = one algo, one day): child ≤ `--max-child`, notional ≤ Rs 50
lakh, long and short ≤ the parent quantity, loss Rs 10 lakh. CLI overrides: `--max-open-orders`,
`--max-orders-per-sec`, `--collar-bps`, `--max-loss`. In `desk`: per (client, instrument) a full engine, plus per
account `--account-gross-cr`, `--account-open`, `--account-rate`, and a loss kill.

## 2. Reservations

| event | reservation | position |
|---|---|---|
| approval (`check_and_reserve`) | + qty at the valuation price, **before** the order is sent | – |
| fill (partial or full) | − fill qty | ± fill qty, exact notional |
| PENDING_CANCEL | unchanged (it can still fill) | – |
| replace approved | max(old, new leaves) at max(old, new) price | – |
| REPLACED / replace rejected | new terms / old terms | – |
| CANCELLED, REJECTED, FILLED | released | – |
| link lost → UNCERTAIN | **unchanged** (worst case) | – |
| STATUS NOT_RECEIVED → REJECTED | released | – |
| duplicate or late report | nothing: the OMS drops it, `sync` sees no difference | – |
| journal restore (`adopt`) | taken as found | fills counted |

Risk does not read reports itself. `sync()` takes the OMS's result for the order and applies only the difference
from what it saw last, so it is idempotent and there is no second state machine to disagree with the OMS.

## 3. Atomic check-and-reserve, and why atomics are not enough

`check_and_reserve` is one function: nothing approves without reserving, nothing reserves without approving, and the
reservation exists before Execution sends. Two intents one after the other always see each other.

- **Single-threaded programs:** one thread owns the engine, so the call is atomic by ownership.
- **Several threads:** `ConcurrentRiskEngine` puts one `std::mutex` around every operation. A decision reads about
  eight values (position, working buys and sells and their notionals, parent totals, open count, rate ring) and
  writes about six. Atomics make each value consistent on its own, not with the others. Check-then-act on an atomic
  lets two threads both pass before either adds. A CAS loop fixes one counter, but not two limits at once.
  `test_atomics_alone_are_not_enough` replays the bad interleaving deterministically. `bench_risk` shows it with real
  threads: 9,967 and 1,225 approvals over the limit in two Phase 4 runs and 0 in a third; 16,684 and 27,284 in the
  two final validation runs. That third run is the lesson: a
  race test that passes proves nothing.
- **Sharded desk:** one risk thread owns `AccountRisk` (single writer). Shards send requests over SPSC rings. Orders
  on different instruments are decided one after another against one running account total, so they cannot each
  pass and together exceed the limit (`test_account_risk: shared_gross_limit_across_symbols`).

## 4. Over-execution defences, in layers

1. The strategy counts filled + working as done.
2. The parent check refuses a child that would take filled + working past the parent
   (`parent_check_prevents_over_execution`: a strategy that forgets its working orders, on a link with a 3-tick
   delay, buys more than its 1,000-share parent without the check, and exactly 1,000 with it).
3. Reservations stay through pending cancels and uncertain orders.
4. Nothing is resent after a reconnect.
5. The exchange refuses a repeated client order id.

## 5. Kill switch

Trips on total P&L ≤ −max_loss (P&L = sells − buys + position × last), on a drawdown from the peak, or by hand. It
**latches**: a recovering P&L does not clear it. `reset_kill_switch(reason)` needs a reason, and if the limit is
still breached the next check trips it again. `--risk-state FILE` persists it: written to a temporary file, `fsync`,
`rename`, then `fsync` of the directory, so a crash leaves the old state or the new one, never half a file. An
unparsable file counts as tripped (fail closed). Operator commands: `--trip-kill-switch WHY` and
`--reset-kill-switch WHY`. Limitation: it blocks new orders but does not cancel working ones.

## 6. Decision log

Every decision (pass or refusal, with the measured value and the limit), parent registrations, restores, trips and
resets: a 64-byte record in a ring allocated at construction. `--risk-log FILE` writes it as CSV at day end, off the
hot path. It is an engineering audit trail, not a regulatory one: it is in memory until written, and nothing chains
or signs the records.

## 7. Invariants (checked after every day of every pipeline since the final phase)

`RiskEngine::check_invariants`: no negative reservation; released reservations hold nothing; open count, reserved
quantity and notional per side, position and filled notionals all equal the sums over reservations; for every
parent, filled + reserved ≤ parent quantity. The day-end check adds the OMS invariants, filled ≤ parent, and
peak worst-case long and short ≤ their limits. `Desk::check_invariants` adds: ledger == every parent's OMS == the
pair engine for every (client, instrument), every account total == the sum of its pairs, and gross and open orders
within the limits at every approval.

## 8. Verified (final validation, `results/final/risk/`; numbers in `results/final/summary.txt`)

| scenario | result |
|---|---|
| one open order at a time, 3-bar order delay | refusals counted and reported, invariants hold |
| collar 0 bps | every order refused, nothing filled |
| loss limit Rs 1 with `--risk-state` | trips, written to the state file |
| restart with the tripped file | no fills |
| `--reset-kill-switch` | needs the explicit command; trading resumes after it |
| desk, account gross Rs 1 crore, 8 open orders, 2% packet loss, 100 instruments | invariants hold |

Measured (`bench_risk`, Release, Phase 4): `check_and_reserve` p50 100–110 ns (including ~25 ns of clock read),
`sync` 60 ns; with a mutex and 4 threads, throughput falls (the lock serialises them and its cache line bounces).
