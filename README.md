# mini_oms

A small C++17 trading stack replaying real NSE data through
Feed Handler → Strategy → Pre-trade Risk → Execution → OMS, against a simulated exchange.

## Build and test (WSL / Linux)

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/mini_oms data/RELIANCE_1m.csv
```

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
| Exchange (sim) | `exchange_sim.h` | Replays ticks, fills orders at the touch, rests non-crossing limits |
| 1 Feed Handler | `feed_handler.h` | Sequence-gap detection, drops stale/bad ticks, keeps `MarketState` |
| 2 Strategy | `strategy.h` | Market state + position → `OrderIntent` |
| 3 Pre-trade Risk | `risk.h` | Fat-finger, notional, worst-case position, latched kill switch |
| 4 Execution | `execution.h` | Registers the order with the OMS, sends it through an `OrderGateway` |
| 5 OMS | `oms.h` | Order state machine, position, average price, realized/unrealized P&L, fill log |

All messages between boxes are defined in `types.h`.

## Data limitations

Free data is 1-minute OHLCV bars, not real quotes. Each bar becomes one tick:
`last = close`, `bid/ask = close ∓ 0.05` (synthetic spread).
All prices are stored as integer paise.

## Status

- [x] Phase 0: project layout, CMake, tests
- [x] Phase 1: core types, CSV loader, data fetch
- [x] Phase 2: all 5 boxes in one process
- [ ] Phase 3: TWAP / VWAP
- [ ] Phase 4: exchange as separate process, UDP feed
- [ ] Phase 5: TCP order entry
- [ ] Phase 6: latency measurement
- [ ] Phase 7: analysis and write-up
