# Network protocols

The simulator's two wire protocols, market data over UDP and order entry over TCP, plus the market-data recovery
service and the session layer. All of them are **this repository's own simulated formats**: not NSE/BSE's, not FIX,
not certified against anything. Both ends are built from the same source, on one machine (127.0.0.1).
Design detail: [architecture.md §3](architecture.md#3-wire-formats-simulated-not-nsebse-formats) (formats) and
§14 (recovery state machines).

```
 exchange ──UDP line A (unicast or multicast)──┐
          ──UDP line B──────────────────────────┴─> MdReceiver ─> FeedArbiter ─> FeedRecovery ─> FeedHandler
          <──TCP :31002 RetransmitRequest / SnapshotRequest── (only when both lines lost a tick)
          <══TCP :31001 Logon / NewOrder / Cancel / Replace / Status / Heartbeat══ TcpOrderGateway (one per pipeline)
          ══> LogonAck / ExecReport / CancelReject / Heartbeat (+ replay after logon) ══>
```

## 1. Encoding rules (both protocols)

- Fixed-size, `#pragma pack(1)`, trivially copyable structs. Encode and decode are `memcpy`.
- **Host byte order** (little-endian on both ends). A real protocol fixes the byte order explicitly. This one doesn't
  need to, and says so.
- Integers only: prices in paise (`int64`), quantities in shares, times in ns.
- Packed fields are never bound to a reference (`std::max(t.seq, x)` on a packed field is misaligned undefined
  behaviour). The values are copied first. The Phase 9 UBSan build found five such places, all fixed.

## 2. Market data (UDP, `md_protocol.h`)

| message | size | content |
|---|---:|---|
| tick packet | 48 B | header {magic, version 1, type} + `Tick` {seq u64, ts_ns i64, bid, ask, last i64, volume u32} |
| EndOfSession | 48 B | header + last seq; sent 3 times so a loss at the very end is still detected |
| `MdPacketV2` (desk, in-process) | 60 B | version 2: instrument id + channel seq + `Tick` whose seq is the instrument's own |

- One datagram, one packet. A wrong size, magic or version is counted as bad and dropped. v1 and v2 refuse each other.
- **A/B lines**: every tick is sent on both. `FeedArbiter` delivers each seq once and in order, holds ticks that
  arrive early (`std::map`), and counts duplicates. A hole waits `ab_wait` (10 ms) for the other line.
- **Multicast** (`--mcast-a/--mcast-b`): join on an interface (default 127.0.0.1), loopback, TTL 1. The packets
  never leave the machine.
- Loss injection: `--drop-a/--drop-b P` (seeded, so the same packets are lost on every run).

## 3. Market-data recovery (TCP, `md_recovery.h`, its own version byte)

| request | answer |
|---|---|
| `RetransmitRequest {req_id, from, count}` 20 B | count × `RecoveredTick` 52 B, then `RetransmitDone {status OK / OUT_OF_WINDOW / TOO_LARGE, ...}` 29 B |
| `SnapshotRequest {req_id}` 8 B | `Snapshot {status OK / EMPTY / UNAVAILABLE, Tick}` 53 B |

`FeedRecovery`: Live → (hole waited 10 ms) Retransmitting → Live; a hole larger than 10,000 ticks, or one out of the
exchange's window (`--retransmit-window`, default 65,536), goes to Snapshotting. A snapshot is the latest tick:
prices are restored exactly, and the volume of the skipped ticks is lost and counted. If that fails too, the feed is
**Stale**. Ticks still update the state, but `MarketState.valid` is false and the strategy is not called, so no new
orders, until a snapshot applies (retried every 500 ms). Ticks behind a hole are buffered, bounded by `max_pending`.
Past it, the oldest hole is skipped and counted (`overflows`), and recovery resynchronises with a snapshot.

## 4. Order entry (TCP, `order_protocol.h`, version 4)

Every message starts with a 4-byte header {length u16, type, version}. `length` covers the whole message.

| message | size | direction | notes |
|---|---:|---|---|
| `NewOrderMsg` | 31 | → exchange | cl_ord_id, side, MARKET/LIMIT, qty, limit_px, DAY/IOC/FOK |
| `CancelRequestMsg` | 12 | → exchange | cl_ord_id |
| `ReplaceRequestMsg` | 28 | → exchange | cl_ord_id, new **total** qty, new px |
| `ExecReportMsg` | 86 | ← exchange | ACK / FILL / REJECT / CANCELLED / REPLACED / STATUS; exch_order_id, exec_id, last qty/px, cum, leaves, order qty, limit, ts, reason |
| `CancelRejectMsg` | 38 | ← exchange | response to CANCEL or REPLACE, reason (UnknownOrder, TooLateToCancel, ...) |
| `LogonMsg` | 24 | → exchange | session_key (non-zero), last_exec_id (resume point), heartbeat_ms |
| `LogonAckMsg` | 21 | ← exchange | NEW / RESUMED / UNKNOWN_SESSION, instance_id (changes when the exchange restarts), replayed count |
| `HeartbeatMsg` | 12 | both | ts |
| `StatusRequestMsg` | 12 | → exchange | cl_ord_id; answered with a STATUS report, or reason NOT_RECEIVED |

**Versioning.** The decoder refuses any other version as a protocol error and drops the connection. There is no
negotiation and there are no mixed versions; both programs are upgraded together. History: v1 → v2 (Phase 1: tif,
leaves, reason), v2 → v3 (Phase 2: cancel/replace, CancelReject, ids and cum on every report), v3 → v4 (Phase 3: the
session layer, existing messages unchanged). A client that does not log on is an *anonymous* session with exactly
the v3 behaviour.

**Framing: `StreamDecoder`.** TCP delivers a byte stream: one `recv` can hold half a message or several. The decoder
appends bytes to a reused buffer and hands out only whole messages. An impossible length, an unknown type or a
wrong version throws, and the connection is closed, because nothing after a framing error can be trusted. Tested
one byte at a time and with many messages per read (`test_order_protocol`).

## 5. Session layer (Phase 3)

| mechanism | client (`TcpOrderGateway`) | exchange (`OrderServer`) |
|---|---|---|
| identity | `session_key` survives reconnects | sessions outlive connections; a new connection can take over a session (the old one's unread input is processed first) |
| replay | logs on with the highest exec id it has seen | resends every logged report after it, **before** LogonAck |
| dedup | never resends an order | refuses a repeated cl_ord_id (REJECT DUPLICATE_ID), after any queued reports for the original |
| liveness | heartbeat after 500 ms of silence; dead after 3 silent intervals | same rule per connection |
| reconnect | backoff min(2,000, 50 × 2^n) ms, at most 8 attempts in a row, then Failed | – |
| doubt | `StatusRequest` for each UNCERTAIN order | answers from the engine, or NOT_RECEIVED |
| disconnect | link Down: sends are dropped and counted, never queued | `--cancel-on-disconnect 1` (default) cancels the session's resting orders and logs the CANCELLED reports for replay |

**Socket handling (`tcp.h`).** Non-blocking sockets. `TCP_NODELAY` on both ends (a 31-byte order should not wait for
Nagle; Phase 9 measured no difference on loopback at this load, and `MINI_OMS_TCP_NAGLE=1` re-enables Nagle for
that experiment). `MSG_NOSIGNAL`, so a dead peer is an error code, not SIGPIPE. `BufferedConn` keeps a bounded output
queue (4 MiB): partial writes resume where they stopped, `EINTR` retries, `EAGAIN` waits for `POLLOUT`, and a peer
whose queue passes the bound is dropped instead of stalling the feed and every other session. Tested with an
injectable `IoOps` that returns short writes, EINTR and EAGAIN (`test_session_recovery: partial_writes_eintr_eagain`).

**Transport vs execution guarantees.** TCP gives in-order, lossless bytes *while one connection lasts*. It says
nothing about whether the exchange acted on an order whose connection died, whether a report was read, anything
across two connections, or a hung peer whose kernel keeps the socket open. Those are the gaps the session layer
fills: identity, replay by exec id, dedup, heartbeats, an explicit UNCERTAIN state, STATUS, and the journal.

## 6. Fault injection and what it showed (final validation, `results/final/network/`)

Exchange options: `--drop-a/--drop-b P` (packet loss), `--drop-orders-at T1,T2,...` (cut every order connection
before those ticks), `--cancel-on-disconnect 0|1`, `--retransmit-window N`, `--recovery-port 0` (no recovery
service). Each scenario below journals every pipeline and is reconciled across the process boundary by
`tools/check_two_process.py`: the exchange's own count of accepted orders, executed fills and participant shares
must equal the OMS state rebuilt from the journals.

| scenario | what it exercises |
|---|---|
| clean_book, clean_touch | the baseline, both fill models |
| loss_both_lines | 5% loss on each line, TCP retransmission |
| loss_no_recovery | the same losses, holes skipped after the A/B wait |
| cuts_and_loss | 3 cuts + loss: reconnect, replay, reconciliation |
| cuts_keep_orders | 4 cuts with orders left resting (`--cancel-on-disconnect 0`) |
| cuts_touch | 5 cuts, touch model, 10% loss on line A |
| multicast | multicast lines with loss |
| snapshot_fallback | retransmission window of 4 ticks: holes recovered by snapshot |
| stale_feed | no recovery service: unrepairable holes mark the feed stale |
| threads_mt | the five-thread pipeline over UDP and TCP, with cuts |
| anonymous_cuts | the pre-Phase 3 protocol: no reconciliation, only UNCERTAIN |

Results are in `results/final/summary.txt`; [README](../README.md#verified-results) has the totals.

## 7. Measured costs (this machine: WSL2, 4 vCPU, loopback; details in `results/analysis.md`)

| what | p50 | notes |
|---|---:|---|
| encode a NewOrder / decode an ExecReport (`bench_hotpath`) | ~25 ns each | memcpy and checks |
| md packet decode + arbitration | 5–25 ns | |
| one loopback TCP `send` | 8–30 µs | the kernel, not the code |
| tick-to-trade over UDP + TCP, 2,000 ticks/s | 54–70 µs (Release, 5 runs); spin 41–80 µs | final phase; Phase 9 saw 52.5 → 26.1 µs with spin |
| a market-data recovery round trip | ~100 µs (p99 0.2–0.5 ms) | plus the 10 ms A/B wait |
| a reconnect + reconciliation | milliseconds | backoff starts at 50 ms |
