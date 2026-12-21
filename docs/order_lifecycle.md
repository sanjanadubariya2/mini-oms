# Order lifecycle

How one child order lives and dies in mini_oms: its states, the reports that move it between them, the races, the
identifiers, the accounting, and what proves each rule. Design detail: [architecture.md §5](architecture.md#5-order-lifecycle-upgrade-phase-2)
(lifecycle), §14 (recovery), §15 (risk reservations).

Everything here is the simulator's own protocol. The ideas follow FIX (ClOrdID, ExecID, CumQty, LeavesQty), but this
is **not** a FIX implementation and makes no compliance claim. The "exchange" is a program in this repository.

## 1. Parent and child

A **parent order** ("buy 5,000 RELIANCE between 09:30 and 15:00") belongs to the strategy. Risk registers it
(`RiskEngine::register_parent`), and every child is reserved against it. A **child order** is what the OMS tracks and
the exchange sees. In `mini_oms` there is one parent per algo per day and one exchange session per parent. In `desk`
every parent has its own OMS and session. A parent's children are exactly the orders in its OMS.

## 2. States (`OrderStatus`, `types.h`)

| state | meaning | live? | reserves |
|---|---|---|---|
| PENDING_NEW | sent, no answer yet | yes | its quantity |
| WORKING | acknowledged, nothing filled | yes | its leaves |
| PARTIALLY_FILLED | some filled, some working | yes | its leaves |
| PENDING_CANCEL | cancel sent, not confirmed | yes | its leaves (it can still fill) |
| PENDING_REPLACE | replace sent, not confirmed | yes | max(old leaves, new qty − cum) |
| UNCERTAIN | the OMS can no longer know (link lost, or a fill that does not add up) | yes | its last reservation |
| FILLED | cum = qty | no | 0 |
| CANCELLED | confirmed by the exchange | no | 0 |
| REJECTED | refused by the exchange, or STATUS said NOT_RECEIVED | no | 0 |

```
                       request_cancel()                       CANCELLED
                 +--------------------> PENDING_CANCEL ------------------> CANCELLED
                 |                        |  ^ FILL (stays pending,          (released on
                 |        CANCEL_REJECT   |  | fewer leaves)                 confirmation only)
                 |   <--------------------+  |
 PENDING_NEW --ACK--> WORKING --FILL--> PARTIALLY_FILLED --FILL (leaves 0)--> FILLED
     |                 |  ^                  |  ^
     | REJECT          |  | REPLACED /       |  | REPLACED / CANCEL_REJECT
     v                 |  | CANCEL_REJECT    |  |
  REJECTED             +--+-----------> PENDING_REPLACE --FILL (leaves 0)--> FILLED
                    request_replace()        (old terms in force until REPLACED)

 any live state --(connection lost, or a FILL whose cum_qty disagrees)--> UNCERTAIN
 UNCERTAIN --(a later report whose cum_qty matches what the OMS has seen)--> the state that report implies
```

Only exchange reports move an order, apart from the two client requests (`request_cancel`, `request_replace`), which
the OMS applies before sending them. One outstanding request per order: a request is refused unless the order is
WORKING or PARTIALLY_FILLED.

## 3. The races, and what the OMS does (all deterministic)

| situation | behaviour | test (`tests/test_order_lifecycle.cpp`) |
|---|---|---|
| a fill arrives while a cancel is pending | applied; stays PENDING_CANCEL with fewer leaves; reservation = new leaves | `pending_cancel_keeps_its_reservation_and_takes_fills` |
| fully filled before the cancel completes | FILLED; the later CANCEL_REJECT (TooLateToCancel) is counted in `late_rejects`, changes nothing | `filled_before_the_cancel_completes` |
| replace rejected | back to WORKING / PARTIALLY_FILLED with the **old** terms | `rejected_replace_keeps_the_old_terms` |
| duplicate report (same or older exec id for that order) | dropped before any state change, counted | `duplicate_and_unknown_reports` |
| report for an unknown order | counted as an anomaly, nothing changes | same |
| a report illegal for the state (fill before ACK, second ACK, overfill, ...) | anomaly, state unchanged | `illegal_transitions_change_nothing` |
| FILL whose cum ≠ OMS cum + last qty | a report went missing: UNCERTAIN, fill not applied | `uncertain_orders` |
| order connection lost | every live order → UNCERTAIN; the pipeline sends nothing new | `pipeline_disconnect_makes_orders_uncertain` |
| fill races a cancel over real TCP | same outcomes as in-process | `tcp_fill_races_cancel` |

## 4. Identifiers

| id | who assigns | scope | FIX analogue |
|---|---|---|---|
| client order id (`Order::id`) | the OMS, 1, 2, 3, ... per session | one exchange session | ClOrdID (FIX gives a cancel or replace its own new ClOrdID; here the request reuses the order's id) |
| exchange order id | the matching engine | the engine | OrderID |
| exec id | the exchange, one counter for the whole exchange, only increasing | every report | ExecID |
| session key | the client, survives reconnects | the order session | (session identity) |

Because exec ids only increase within a session, they are both the **duplicate filter** (a report not newer than the
last one seen for its order is dropped) and the **replay cursor** (`Logon{last_exec_id}`: the exchange resends every
report after it).

## 5. Accounting

- Per order: `cum_qty` and `cum_notional` (paise × shares, exact `int64`), `leaves = qty − cum`. The average price is
  computed only for display and rounded half up (`rounded_avg_price`). Nothing accumulates a rounded value.
- Position: `open_cost_` holds the exact cost of the open shares. A flip from long to short realises P&L on the
  closing part and opens the remainder at the fill price.
- **Reservations** follow the state table in §2. The strategy counts `filled + reserved` as done, so an order in
  flight, a pending cancel and the larger terms of a pending replace can never be sent twice.

**Invariants** (`OMS::check_invariants`, run by the tests and, since the final phase, at every day end of every
`mini_oms` pipeline; a failure exits with status 3):

1. every fill belongs to a known order;
2. per order, cum qty and cum notional equal the sum of its fills;
3. 0 ≤ cum ≤ qty, and FILLED means cum = qty;
4. each order's reservation matches its state;
5. open buy and sell quantities equal the sums of the reservations;
6. bought, sold and both notionals equal the fill log;
7. position = bought − sold.

On top of those, the day-end check (`day_invariant_failure`, `src/session.cpp`) requires the risk engine's own
invariants (§15 of the architecture), filled ≤ the parent quantity, nothing traded on the other side, and a peak
worst-case long and short exposure within the limits.

## 6. Recovery: what "uncertain" means and how it is settled

TCP guarantees bytes on one connection, not orders. An order whose connection dropped after `send()` may or may not
have reached the exchange. A fill the exchange sent may never have been read. So:

1. Link lost: every live order → UNCERTAIN, reservations kept at the worst case, no new orders (intents are
   *held*, counted, and not queued).
2. Reconnect with `Logon{session_key, last_exec_id}`. The exchange replays every report after that id **before**
   `LogonAck`, so the replay is applied before trading could resume.
3. Reconciling: a `StatusRequest` for each order still uncertain. The exchange answers from its engine, or
   `NOT_RECEIVED` (→ REJECTED, reservation released).
4. Live again only when nothing is uncertain. If the exchange restarted (unknown session) or an answer contradicts
   the OMS, the pipeline goes to **Failed** and stops. That is an operator decision, because the remaining automatic
   options (resubmit, or assume) can duplicate an order or lose a position.

Orders are **never resent** automatically. The exchange refuses a repeated client order id
(`exchange_refuses_duplicate_client_order_ids`).

## 7. Journal and restart

`--journal DIR` writes, before acting on it: each NewOrder (after the OMS assigns the id, before the send), each
cancel or replace, each report (before the OMS applies it), and each outage. Records are CRC-32 framed. Since Phase 9
the journal is a shared file mapping: a record is a memory copy into the page cache, and it survives a process crash
but not a power cut (`FsyncPolicy::Always` adds `msync`). `--replay-journal FILE` calls the same OMS functions in the
same order and prints the rebuilt state with its invariants. A restart replays the journal, logs on from the highest
exec id, marks live orders UNCERTAIN, and reconciles as in §6 (`trading_process_restart`).

## 8. Verified end to end (final validation, `results/final/`)

- `integration/journal`: 34 journals (five algos × 7 days, one skipped VWAP day): every rebuilt OMS holds its
  invariants, and the rebuilt bought quantity equals the run's `algo_days.csv`.
- `network/*`: 12 two-process runs (loss on one or both lines, order connections cut up to five times, orders kept
  resting across cuts, multicast, threads, the anonymous protocol). In every one the exchange's own count of orders,
  fills and shares equals the sum over the rebuilt journals, and no client order id was accepted twice
  (`tools/check_two_process.py`).
