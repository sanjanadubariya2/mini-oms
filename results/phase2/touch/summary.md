# Baseline summary

```
date:      2026-12-19T08:22:13+00:00
commit:    7b796ab (dirty)
kernel:    Linux 6.18.33.2-microsoft-standard-WSL2 x86_64
os:        Ubuntu 26.04.1 LTS
cpu:       AMD Ryzen 7 6800H with Radeon Graphics
vcpus:     4
memory:    9 GiB
clock src: tsc
compiler:  g++ (Ubuntu 15.2.0-16ubuntu1) 15.2.0
cmake:     cmake version 4.2.3
reps:      5
fill model: touch
```

## Tests

- Debug: 100% tests passed, 0 tests failed out of 18; compiler warnings/errors: 0
- RelWithDebInfo: 100% tests passed, 0 tests failed out of 18; compiler warnings/errors: 0
- Release: 100% tests passed, 0 tests failed out of 18; compiler warnings/errors: 0

```
CMAKE_CXX_FLAGS_RELWITHDEBINFO:STRING=-O2 -g -DNDEBUG
CMAKE_CXX_FLAGS_RELEASE:STRING=-O3 -DNDEBUG
CMAKE_CXX_FLAGS_DEBUG:STRING=-g
```

## Deterministic replay

```
RelWithDebInfo run 1: identical
RelWithDebInfo run 2: identical
Release run 1: identical
Release run 2: identical
Debug run 1: identical
Debug run 2: identical
matches the Phase 0 baseline checksums (results/baseline)
matches results/phase3.txt
tables identical to the in-process run
```

## In-process latency (file feed, nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 20 | 30 | 31 | 31..40 | 70 | 120..1,543 |
| strategy | 4,875 | 30 | 50 | 60 | 60..90 | 230 | 220..1,543 |
| risk check | 858 | 20 | 30 | 40 | 31..60 | 60 | 50..1,493 |
| order send | 858 | 60 | 80 | 291 | 201..341 | 1,203 | 682..2,355 |
| tick-to-trade | 858 | 180 | 211 | 481 | 321..1,233 | 1,363 | 1,042..2,675 |
| order round trip | 858 | 90 | 110 | 331 | 231..471 | 1,513 | 1,032..3,117 |

### Release (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 20 | 30 | 31 | 31..31 | 50 | 90..10,731 |
| strategy | 4,875 | 30 | 50 | 60 | 60..60 | 110 | 511..115,724 |
| risk check | 858 | 20 | 30 | 31 | 31..40 | 60 | 50..180 |
| order send | 858 | 80 | 81 | 251 | 171..511 | 872 | 651..1,202 |
| tick-to-trade | 858 | 190 | 201 | 421 | 290..641 | 992 | 852..116,065 |
| order round trip | 858 | 100 | 111 | 300 | 200..551 | 1,383 | 961..1,803 |

### Debug (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 40 | 41 | 40..60 | 70 | 181..57,692 |
| strategy | 4,875 | 131 | 180 | 231 | 201..281 | 381 | 901..20,500 |
| risk check | 858 | 80 | 100 | 160 | 131..180 | 381 | 361..11,192 |
| order send | 858 | 180 | 220 | 461 | 431..571 | 1,954 | 1,734..2,474 |
| tick-to-trade | 858 | 601 | 652 | 1,082 | 912..1,152 | 15,550 | 2,645..19,538 |
| order round trip | 858 | 430 | 491 | 812 | 761..902 | 3,737 | 3,557..4,448 |

## Packet loss (5% random loss per line, 2,625 ticks)

| seed | one line: lost | A+B lines: lost |
|---:|---:|---:|
| 1 | 126 | 8 |
| 2 | 137 | 3 |
| 3 | 125 | 8 |

## Late fills vs replay rate (two processes, RelWithDebInfo)

| run | TWAP late | VWAP late | total | share |
|---|---:|---:|---:|---:|
| rate0 | – | – | – | run failed: `error: connect 127.0.0.1:31001: Connection refused` |
| rate20000 | 308 / 462 | 263 / 396 | 571 / 858 | 66.6% |
| rate10000_1 | 174 / 462 | 160 / 396 | 334 / 858 | 38.9% |
| rate10000_2 | 220 / 462 | 223 / 396 | 443 / 858 | 51.6% |
| rate10000_3 | 200 / 462 | 203 / 396 | 403 / 858 | 47.0% |
| rate10000_4 | 167 / 462 | 146 / 396 | 313 / 858 | 36.5% |
| rate10000_5 | 235 / 462 | 213 / 396 | 448 / 858 | 52.2% |
| rate2000 | 5 / 462 | 6 / 396 | 11 / 858 | 1.3% |
| rate500 | 3 / 462 | 3 / 396 | 6 / 858 | 0.7% |

## Two-process latency at 10,000 ticks/s (nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| md receive -> pipeline | 4,875 | 4,378 | 45,288 | 280,942 | 124,751..3,717,462 | 2,772,680 | 1,748,938..9,628,172 |
| feed handler | 4,875 | 31 | 80 | 140 | 121..171 | 311 | 331..97,479 |
| strategy | 4,875 | 70 | 231 | 381 | 371..431 | 9,839 | 13,957..200,528 |
| risk check | 858 | 80 | 130 | 251 | 191..340 | 682 | 430..45,818 |
| order send | 858 | 20,098 | 49,426 | 174,888 | 85,345..188,905 | 620,739 | 264,100..1,020,792 |
| tick-to-trade | 858 | 45,548 | 95,495 | 363,593 | 206,499..3,735,697 | 1,058,295 | 290,351..3,903,762 |
| order round trip | 858 | 62,030 | 125,843 | 530,731 | 226,277..611,852 | 1,033,517 | 850,609..1,638,916 |

