# Execution algorithms

The five strategies, how each decides, when each is appropriate, how they are evaluated, and the C++ design behind
them. Design detail: [architecture.md §18](architecture.md#18-execution-algorithms-pov-iceberg-passive-upgrade-phase-7)
and §19 (TCA). Results: `results/phase7/summary.md`, `results/phase8/tca_summary.md`.

**Simulated.** Every fill comes from the simulator: one historical 1-minute bar per tick, a synthetic spread, and
synthetic order book depth. The algorithms are real logic. Their results describe that model, not NSE.

## 1. The common shape

A **parent order** (side, quantity, window `--start/--end`, `--max-child`, optional `--limit`, `--urgency`) is worked
by one strategy instance per day. On every tick the strategy sees only the current `MarketState` (cumulative totals
so far) and its `PositionView` (filled, reserved), and returns at most one `OrderIntent`. Everything it sends goes
through risk (`check_and_reserve`) first.

Progress is always `filled + working`: an order in flight counts as done until it is resolved, so a strategy cannot
send the same shares twice. The parent check in risk is the second guard.

## 2. The algorithms

| algo | decides by | sends | appropriate when | weakness |
|---|---|---|---|---|
| **TWAP** | equal share per time bucket (`--slice-min`), cumulative target + catch-up | market orders ≤ max child | no volume forecast worth trusting; predictable footprint | ignores the volume curve; predictable |
| **VWAP** | bucket weights from earlier days' volume (`--lookback`, `--profile sum\|median\|capped`, `--blend-pct`) | market orders | the benchmark is VWAP and history predicts the curve | with ≤ 5 days, the profile copies one-off spikes |
| **POV** | target = printed external volume × r / (1 − r), r = share of *all* volume | market, or IOC at the limit | follow liquidity; size unknown relative to volume | completion not guaranteed at low urgency; chases bursts |
| **Iceberg** | one visible child (`--display`) at a time; replenish when it is done | DAY limit at / behind / across the touch by urgency | hide size; earn the spread | fills only when the price comes to it; may not complete |
| **Passive** | TWAP schedule worked with resting limits; cross when behind by more than a tolerance (10 / 5 / 2% by urgency) | DAY limit, market when behind | patient, spread-sensitive | adverse selection: resting buys fill as the price falls |

Details that matter in an interview:

- **ScheduleStrategy (TWAP/VWAP):** on each tick it sends `target(t) − (filled + open)`, capped at max child. A
  rejected or cancelled remainder is simply still owed, so it is retried on a later tick, never resent at once.
- **POV integer arithmetic:** `ext × r / (10,000 − r)` in basis points, rounded down so it never over-participates.
  Only volume already printed in the window counts. `--tape-includes-own 1` takes our own fills off the tape, so they
  cannot raise our own target. Urgency sets the deadline: low keeps the rate and may end unfilled; medium raises it
  to `--pov-max-rate-bps` for the last 30 minutes; high also draws a straight line to the full parent.
- **Iceberg is broker-side:** every slice is a new order with a new id, a new risk check and a round trip. A native
  exchange iceberg (NSE "disclosed quantity") refreshes inside the exchange under one order id. This simulator's
  exchange has none, and the docs say so. A partial fill keeps its place (no replenish until the slice is done).
  Amend (smaller, new limit) and cancel are supported.
- **Passive** re-prices its child when the touch moves `--passive-reprice-ticks` away, and in the final window
  cancels and takes what is left (medium and high urgency).
- **VWAP profiles:** `sum` (total volume per bucket), `median` (median daily share per bucket), `capped` (mean
  share, each capped at a multiple of the bucket's median), and an optional TWAP blend. All are built from **whole
  earlier days** only.

## 3. Honesty of the simulation (look-ahead and fills)

| risk of self-deception | guard |
|---|---|
| deciding on a bar before it ended | `--bar-stamp close` stamps each bar at its end (default `open` keeps older outputs byte-identical) |
| a profile built with the day being traded | profiles use earlier days only; `tca.py` recomputes them and fails on a difference; a rerun with the last day removed must not change earlier days |
| a strategy reading the future | the replay hands over one tick at a time. `test_no_look_ahead` changes every tick after 12:00 (prices +Rs 5, volumes ×3) and requires every earlier fill to be identical, for all five algos |
| "touching my price means I filled" | `--passive-fill through`: a resting order fills only when the market trades *through* it (the unseen queue ahead takes the touch); `--touch-fill-pct` for a probability in between |
| free liquidity | synthetic depth per level `max(--depth-min, --depth-bps of bar volume)`; `--impact-bps` / `--impact-decay-pct` for lasting impact |
| zero latency | `--order-delay-ticks N`: every request reaches the exchange N bars later |

## 4. Evaluation

**Phase 7: each algo alone** (`tools/phase7_compare.sh`, `results/phase7/summary.md`). 6 days, buy 5,000 shares
09:30–15:00, `--bar-stamp close --passive-fill through`, medium urgency, recomputed independently from the fills:

| | TWAP | VWAP | POV 0.05% | iceberg 200 | passive |
|---|---:|---:|---:|---:|---:|
| completion | 100% | 100% | 93.8% | 61.3% | 100% |
| vs market VWAP, filled shares (bp) | −3.2 | −2.7 | −1.7 | −21.4 | +1.3 |
| shortfall vs arrival, unfilled charged (bp) | −26.1 | −25.6 | −26.0 | −22.7 | −21.7 |
| filled by resting orders | 0% | 0% | 0% | 100% | 92% |
| gap from the market's volume curve (pp) | 5.1 | 7.4 | 9.5 | 24.1 | 5.4 |

**Phase 8: TCA** (`python tools/tca.py all`, `results/phase8/tca_summary.md`). The observed bars plus 7 synthetic
scenarios (rising, falling, sideways, high volatility, low liquidity, volume spikes, a 30-day bootstrap) and
one-model-at-a-time sensitivity runs. Walk-forward calibration. Paired differences against TWAP with bootstrap 95%
confidence intervals and sign-flip tests, Holm-corrected. Every metric is reconciled against the C++ logs.

What the evidence supports, and what it does not:

- **No strategy is shown better than another.** With 6 days, the smallest p-value a paired sign-flip test can give
  is 0.031, and nothing survives correction for 8 comparisons.
- **The −26 bp shortfall is the market, not the algorithm:** RELIANCE fell that week. The same schedules cost about
  +50 to +90 bp on rising synthetic days.
- **Benchmarks can be gamed by not trading:** iceberg's −21 bp vs VWAP is on the 61% it filled, which it bought only
  on down-moves. With the unfilled part charged at the window's last price, it is no better.
- **Execution quality ≠ profitability.** These are costs against benchmarks for a fixed parent order. Whether buying
  RELIANCE was a good idea is a different question, and not this system's job.

## 5. C++ design

| pattern | where | why |
|---|---|---|
| Strategy (runtime polymorphism) | `Strategy` interface: `on_market` returns `std::optional<OrderIntent>` | one virtual call per tick is negligible (~8 ns for TWAP, `bench_hotpath`); algos are swappable per run |
| Non-virtual defaults for optional hooks | `manages_orders`, `manage`, `on_sent` with no-op defaults | TWAP/VWAP/periodic unchanged; the hot path gains one call returning false |
| Capability interface | `OrderControl` (cancel, replace, look up), implemented by `Pipeline` | a strategy can never touch the OMS, gateway or risk directly; replace still goes through risk |
| Factory | `plan_run(algo, config, history)` → `unique_ptr<Strategy>` | one place that knows every algo; history is the only input, so look-ahead is structural |
| Value types | `ParentOrder`, per-algo parameter structs, `OrderIntent` | no ownership questions; cheap to copy into rings |
| Integer arithmetic | paise, shares, bps, ppm | exact, reproducible across compilers; overflow-checked where it matters |
| Refusal over races | `ThreadedSession` refuses Phase 7 algos | their hooks need the OMS on the strategy's thread; in `--threads mt` that would be a data race |
