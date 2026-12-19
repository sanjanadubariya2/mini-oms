# Baseline summary

```
date:      2026-12-19T07:15:46+00:00
commit:    ea53a4b (dirty)
kernel:    Linux 6.18.33.2-microsoft-standard-WSL2 x86_64
os:        Ubuntu 26.04.1 LTS
cpu:       AMD Ryzen 7 6800H with Radeon Graphics
vcpus:     4
memory:    9 GiB
clock src: tsc
compiler:  g++ (Ubuntu 15.2.0-16ubuntu1) 15.2.0
cmake:     cmake version 4.2.3
reps:      5
fill model: book
```

## Tests

- Debug: 100% tests passed, 0 tests failed out of 17; compiler warnings/errors: 0
- Release: 100% tests passed, 0 tests failed out of 17; compiler warnings/errors: 0
- RelWithDebInfo: 100% tests passed, 0 tests failed out of 17; compiler warnings/errors: 0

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
tables DIFFER from the in-process run (see .diff)
```

## In-process latency (file feed, nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 20 | 30 | 31 | 31..40 | 60 | 240..310 |
| strategy | 4,875 | 30 | 50 | 61 | 60..71 | 110 | 291..391 |
| risk check | 858 | 20 | 30 | 31 | 31..51 | 151 | 70..18,065 |
| order send | 858 | 100 | 170 | 431 | 421..461 | 1,062 | 892..1,122 |
| tick-to-trade | 858 | 691 | 772 | 1,113 | 1,042..1,593 | 18,436 | 14,017..42,573 |
| order round trip | 858 | 130 | 201 | 471 | 460..531 | 1,413 | 1,282..1,503 |

### Release (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 30 | 40 | 31..50 | 60 | 130..732 |
| strategy | 4,875 | 30 | 50 | 70 | 61..80 | 140 | 601..921 |
| risk check | 858 | 30 | 30 | 41 | 31..51 | 340 | 141..19,358 |
| order send | 858 | 100 | 191 | 531 | 441..621 | 1,352 | 1,132..1,664 |
| tick-to-trade | 858 | 741 | 832 | 1,533 | 1,222..1,884 | 17,905 | 2,335..20,309 |
| order round trip | 858 | 130 | 230 | 571 | 471..792 | 1,994 | 1,703..2,215 |

### Debug (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 40 | 40 | 51 | 41..60 | 80 | 270..9,328 |
| strategy | 4,875 | 190 | 240 | 281 | 221..291 | 411 | 6,963..27,294 |
| risk check | 858 | 90 | 111 | 180 | 161..200 | 391 | 340..581 |
| order send | 858 | 792 | 1,132 | 1,483 | 1,223..1,673 | 4,779 | 3,897..10,541 |
| tick-to-trade | 858 | 7,104 | 9,148 | 9,678 | 7,885..10,501 | 31,732 | 20,290..55,068 |
| order round trip | 858 | 1,123 | 1,473 | 1,893 | 1,563..2,124 | 5,510 | 4,930..10,951 |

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
| rate20000 | 316 / 462 | 271 / 397 | 587 / 859 | 68.3% |
| rate10000_1 | 124 / 462 | 114 / 396 | 238 / 858 | 27.7% |
| rate10000_2 | 98 / 462 | 87 / 396 | 185 / 858 | 21.6% |
| rate10000_3 | 131 / 462 | 116 / 396 | 247 / 858 | 28.8% |
| rate10000_4 | 118 / 462 | 99 / 396 | 217 / 858 | 25.3% |
| rate10000_5 | 92 / 462 | 79 / 396 | 171 / 858 | 19.9% |
| rate2000 | 0 / 462 | 0 / 396 | 0 / 858 | 0.0% |
| rate500 | 0 / 462 | 0 / 396 | 0 / 858 | 0.0% |

## Two-process latency at 10,000 ticks/s (nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| md receive -> pipeline | 4,875 | 2,825 | 22,795 | 69,777 | 58,235..78,344 | 1,463,840 | 1,831,313..2,807,582 |
| feed handler | 4,875 | 30 | 61 | 110 | 100..120 | 331 | 571..30,590 |
| strategy | 4,875 | 80 | 191 | 341 | 310..421 | 761 | 912..19,668 |
| risk check | 858 | 60 | 120 | 161 | 151..180 | 682 | 300..13,427 |
| order send | 858 | 13,286 | 34,648 | 55,038 | 47,984..68,034 | 75,518 | 64,076..113,032 |
| tick-to-trade | 858 | 32,243 | 53,375 | 82,211 | 74,586..109,886 | 116,008 | 95,262..165,555 |
| order round trip | 858 | 58,524 | 97,271 | 154,234 | 137,084..179,182 | 310,921 | 183,541..650,550 |

