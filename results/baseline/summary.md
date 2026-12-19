# Baseline summary

```
date:      2026-12-19T06:05:30+00:00
commit:    21df30e (dirty)
kernel:    Linux 6.18.33.2-microsoft-standard-WSL2 x86_64
os:        Ubuntu 26.04.1 LTS
cpu:       AMD Ryzen 7 6800H with Radeon Graphics
vcpus:     4
memory:    9 GiB
clock src: tsc
compiler:  g++ (Ubuntu 15.2.0-16ubuntu1) 15.2.0
cmake:     cmake version 4.2.3
reps:      5
```

## Tests

- Debug: 100% tests passed, 0 tests failed out of 15; compiler warnings/errors: 0
- RelWithDebInfo: 100% tests passed, 0 tests failed out of 15; compiler warnings/errors: 0
- Release: 100% tests passed, 0 tests failed out of 15; compiler warnings/errors: 0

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
matches results/phase3.txt
tables DIFFER from the in-process run (see .diff)
```

## In-process latency (file feed, nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 30 | 31 | 31..50 | 60 | 120..9,699 |
| strategy | 4,875 | 30 | 50 | 60 | 60..100 | 110 | 271..12,454 |
| risk check | 858 | 30 | 30 | 31 | 31..51 | 120 | 60..160 |
| order send | 858 | 60 | 70 | 611 | 501..1,042 | 2,545 | 2,185..5,340 |
| tick-to-trade | 858 | 181 | 200 | 921 | 881..1,282 | 2,675 | 2,305..5,451 |
| order round trip | 858 | 90 | 100 | 1,132 | 752..1,473 | 2,585 | 2,215..5,370 |

### Release (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 30 | 31 | 31..31 | 41 | 60..130 |
| strategy | 4,875 | 30 | 50 | 60 | 60..70 | 90 | 531..148,127 |
| risk check | 858 | 30 | 30 | 31 | 31..40 | 60 | 60..130 |
| order send | 858 | 50 | 51 | 602 | 511..632 | 2,394 | 2,004..8,236 |
| tick-to-trade | 858 | 170 | 181 | 801 | 712..882 | 2,525 | 2,125..8,346 |
| order round trip | 858 | 80 | 81 | 942 | 872..972 | 2,424 | 2,034..8,266 |

### Debug (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 40 | 60 | 41..70 | 71 | 180..12,945 |
| strategy | 4,875 | 150 | 201 | 241 | 230..311 | 381 | 541..102,108 |
| risk check | 858 | 70 | 100 | 130 | 120..200 | 371 | 301..3,857 |
| order send | 858 | 130 | 151 | 1,452 | 1,272..2,114 | 3,847 | 2,355..14,778 |
| tick-to-trade | 858 | 531 | 631 | 2,505 | 2,054..2,565 | 4,419 | 2,735..21,913 |
| order round trip | 858 | 391 | 451 | 2,355 | 2,235..2,465 | 12,364 | 2,595..19,067 |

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
| rate20000 | 264 / 462 | 293 / 396 | 557 / 858 | 64.9% |
| rate10000_1 | 185 / 462 | 151 / 396 | 336 / 858 | 39.2% |
| rate10000_2 | 172 / 462 | 157 / 396 | 329 / 858 | 38.3% |
| rate10000_3 | 130 / 462 | 123 / 396 | 253 / 858 | 29.5% |
| rate10000_4 | 157 / 462 | 158 / 396 | 315 / 858 | 36.7% |
| rate10000_5 | 201 / 462 | 197 / 396 | 398 / 858 | 46.4% |
| rate2000 | 9 / 462 | 9 / 396 | 18 / 858 | 2.1% |
| rate500 | 1 / 462 | 1 / 396 | 2 / 858 | 0.2% |

## Two-process latency at 10,000 ticks/s (nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| md receive -> pipeline | 4,875 | 4,168 | 37,452 | 87,580 | 66,749..313,326 | 329,297 | 352,773..835,497 |
| feed handler | 4,875 | 30 | 81 | 130 | 111..190 | 321 | 381..10,511 |
| strategy | 4,875 | 80 | 240 | 370 | 341..391 | 671 | 922..67,019 |
| risk check | 858 | 80 | 130 | 241 | 181..391 | 832 | 491..10,420 |
| order send | 858 | 22,654 | 39,737 | 59,686 | 55,257..90,325 | 110,654 | 92,399..822,272 |
| tick-to-trade | 858 | 40,618 | 60,748 | 108,229 | 88,521..241,404 | 168,366 | 132,126..827,923 |
| order round trip | 858 | 69,565 | 107,287 | 183,465 | 142,001..302,896 | 447,356 | 245,841..908,002 |

