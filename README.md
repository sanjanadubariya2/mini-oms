# mini_oms

A small C++17 trading stack replaying real NSE data through
Feed Handler → Strategy → Pre-trade Risk → Execution → OMS, against a simulated exchange.

## Build and test (WSL / Linux)

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure

./build/mini_oms                    # TWAP and VWAP: buy 5000/day, 09:30-15:00, every day
./build/mini_oms --algo vwap --side sell --qty 2000 --start 10:00 --end 14:00 --slice-min 15
./build/mini_oms --algo periodic    # Phase 2 placeholder strategy (regression check)
./build/mini_oms --help
```

### Two processes: UDP market data + TCP orders (two terminals)

```bash
# terminal 1: the trading side listens for market data first
./build/mini_oms --feed udp --port-b 30002

# terminal 2: the exchange replays the CSV on lines A and B (5% loss on each)
# and accepts orders on TCP :31001
./build/exchange --port-b 30002 --drop-a 0.05 --drop-b 0.05 --rate 500
```

At `--rate 500` (2 ms per tick) with no loss, the two-process run reproduces the
single-process `--feed file` results exactly. At higher rates orders start filling
on later ticks (see "Order entry" below).

Outputs go to `results/`: `algo_days.csv` (one row per algo per day) and
`fills_twap.csv` / `fills_vwap.csv` (every child fill).

## Get data (Windows or WSL)

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt   # WSL: .venv/bin/python
.venv/Scripts/python tools/fetch_data.py --symbol RELIANCE.NS
```

Yahoo keeps 1-minute bars for only about 7 days, so fetched CSVs are committed to `data/`.

## Pipeline

| Box | File | Job |
|-----|------|-----|
| Exchange | `exchange_sim.h`, `order_server.h` | Fills orders at the touch, rests non-crossing limits; in-process or behind TCP |
| 1 Feed Handler | `feed_handler.h` | Sequence-gap detection, drops stale/bad ticks, keeps `MarketState` |
| 2 Strategy | `strategy.h` | Market state + position → `OrderIntent` |
| 3 Pre-trade Risk | `risk.h` | Fat-finger, notional, worst-case position, latched kill switch |
| 4 Execution | `execution.h` | Registers the order with the OMS, sends it through an `OrderGateway` |
| 5 OMS | `oms.h` | Order state machine, position, average price, realized/unrealized P&L, fill log |

All messages between boxes are defined in `types.h`. `pipeline.h` wires the five boxes together.

## Execution algorithms

A parent order ("buy 5000 between 09:30 and 15:00") is cut into time buckets,
and each bucket gets a share proportional to its weight:

- **TWAP**: every bucket weighs the same.
- **VWAP**: a bucket weighs what the market traded in it over the previous days (`--lookback`, default 5).
  The first day in the file has no history, so VWAP skips it.

`ScheduleStrategy` follows the cumulative target by catching up: on each tick it
sends a market order for `target - (filled + open)`, capped at `--max-child`.
Rejected shares are retried on the next tick, and since open orders count as done
it can never exceed the parent quantity. Risk sets `max_position` to the parent
size as a second guard.

Each day runs on a fresh pipeline and is judged against that day's window:
- **vs VWAP**: average fill price against the market's volume-weighted price in the window.
- **vs arrival**: against the mid price when the window opened (implementation shortfall).
  This mostly measures the market's drift during the day, not execution quality.

Costs are in basis points; positive means worse (paid more on a buy, received less on a sell).

## Market data feed (UDP, A/B lines)

```
exchange ──UDP line A──┐
         ──UDP line B──┴─> MdReceiver ─> FeedArbiter ─> FeedHandler ─> pipelines
```

- **Wire format** (`md_protocol.h`): one fixed 48-byte packet per datagram: 4-byte header
  (magic, version, type) + the packed `Tick`. Packets of the wrong size, magic or version are counted as bad and dropped.
- **A/B arbitration** (`feed_arbiter.h`): the exchange sends every tick on both lines.
  The arbiter delivers each sequence number once, in order. When a packet arrives early (a hole
  before it), it is held for up to 10 ms in case the missing one comes on the other line;
  after that the hole is counted as lost. Copies of something already delivered are duplicates.
- **End of session**: the exchange sends an `EndOfSession` message carrying the last sequence
  number (3 times, in case one is lost), so losses at the very end are counted too. If every copy is
  lost, the receiver stops after 2 s of silence.

Measured on this data with 5% random loss per line: one line loses ~140 of 2625 ticks;
A/B lines together lose ~3 (only ticks dropped on *both* lines).

## Order entry (TCP)

```
mini_oms pipeline ──TCP session──> OrderServer ─> ExchangeSim (per session) ─┐
     OMS <──────── ACK / FILL / REJECT ──────────────────────────────────────┘
```

- **Wire format** (`order_protocol.h`): binary, fixed size per message type, each starting with a
  4-byte header whose `length` covers the whole message. `NewOrder` is 30 bytes, `ExecReport` 37.
- **Stream reassembly**: TCP delivers bytes, not messages; one read can hold half a message or
  several. `StreamDecoder` buffers bytes and hands out only whole messages. An impossible length
  or unknown version drops the connection, since the stream can't be trusted after that.
- **TCP_NODELAY** on both ends: without it, Nagle's algorithm can hold a 30-byte order back
  waiting to batch it with more data.
- **One session per pipeline** (per algo per day): order ids are per session, like trading
  sessions on a real exchange, so TWAP and VWAP can both number from 1. Each session has its own
  matching engine; its resting orders are dropped when it disconnects (cancel on disconnect).
- **Asynchronous reports**: an order's ACK/FILL arrive later, picked up on following ticks.
  Open orders count toward the strategy's progress and the risk limits, so nothing is sent twice.
  At the end of each day `Pipeline::settle()` waits for answers still in flight.
- **The exchange is one single-threaded loop**: it serves order sessions between ticks
  (`ppoll`, sub-millisecond timeouts) and publishes each tick at its scheduled time.

The exchange fills an order against the market *as it is when the order arrives*. If the
exchange has published another tick meanwhile, the fill lands on that later tick: a **late fill**,
the cost of latency. Measured on this machine (WSL2, loopback), share of orders filled late:

| replay rate | time per tick | late fills |
|------------:|--------------:|-----------:|
| full speed  | ~0            | 100%       |
| 20,000/s    | 50 µs         | ~67%       |
| 10,000/s    | 100 µs        | ~27%       |
| 2,000/s     | 500 µs        | ~0.2%      |
| 500/s       | 2 ms          | 0% (results identical to in-process) |

So the tick-to-order round trip here is on the order of 50–100 µs. Phase 6 measures it directly.

## Data limitations

Free data is 1-minute OHLCV bars, not real quotes. Each bar becomes one tick:
`last = close`, `bid/ask = close ∓ 0.05` (synthetic spread).
All prices are stored as integer paise.

The simulated exchange fills every order in full at the touch: there is no queue
position, no market impact and no volume cap, so a 5000-share order costs the same
as a 10-share one. Results compare *schedules* (when to trade), not market impact.

## Status

- [x] Phase 0: project layout, CMake, tests
- [x] Phase 1: core types, CSV loader, data fetch
- [x] Phase 2: all 5 boxes in one process
- [x] Phase 3: TWAP / VWAP
- [x] Phase 4: exchange as separate process, UDP feed with A/B arbitration
- [x] Phase 5: TCP order entry, one session per pipeline
- [ ] Phase 6: latency measurement
- [ ] Phase 7: analysis and write-up
