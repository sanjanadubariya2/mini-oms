# Baseline summary

```
date:      2026-12-19T07:14:13+00:00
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
fill model: touch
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
matches the Phase 0 baseline checksums (results/baseline)
matches results/phase3.txt
tables DIFFER from the in-process run (see .diff)
```

## In-process latency (file feed, nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 20 | 30 | 31 | 31..40 | 60 | 100..141 |
| strategy | 4,875 | 30 | 40 | 60 | 51..70 | 90 | 210..771 |
| risk check | 858 | 20 | 30 | 31 | 31..50 | 80 | 70..150 |
| order send | 858 | 40 | 50 | 120 | 90..180 | 461 | 271..641 |
| tick-to-trade | 858 | 151 | 170 | 271 | 211..290 | 711 | 421..842 |
| order round trip | 858 | 70 | 71 | 150 | 140..210 | 772 | 431..1,122 |

### Release (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 21 | 30 | 31 | 31..50 | 70 | 121..16,833 |
| strategy | 4,875 | 30 | 41 | 60 | 60..70 | 110 | 591..17,474 |
| risk check | 858 | 30 | 30 | 31 | 31..50 | 100 | 70..170 |
| order send | 858 | 60 | 61 | 151 | 140..180 | 912 | 571..9,900 |
| tick-to-trade | 858 | 180 | 191 | 320 | 300..331 | 1,062 | 821..16,562 |
| order round trip | 858 | 90 | 91 | 200 | 180..220 | 1,433 | 912..9,960 |

### Debug (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 40 | 50 | 50..70 | 60 | 181..40,900 |
| strategy | 4,875 | 140 | 180 | 211 | 201..240 | 381 | 11,262..43,726 |
| risk check | 858 | 70 | 90 | 120 | 111..140 | 310 | 270..10,541 |
| order send | 858 | 120 | 141 | 411 | 371..461 | 1,563 | 1,303..9,810 |
| tick-to-trade | 858 | 501 | 561 | 822 | 791..931 | 11,001 | 1,944..40,358 |
| order round trip | 858 | 370 | 421 | 761 | 672..872 | 3,988 | 3,527..309,944 |

## Packet loss (5% random loss per line, 2,625 ticks)

| seed | one line: lost | A+B lines: lost |
|---:|---:|---:|
| 1 | 126 | 8 |
| 2 | 137 | 3 |
| 3 | 125 | 8 |

## Late fills vs replay rate (two processes, RelWithDebInfo)

| run | TWAP late | VWAP late | total | share |
|---|---:|---:|---:|---:|
| rate0 | 462 / 462 | 396 / 396 | 858 / 858 | 100.0% |
| rate20000 | 286 / 462 | 238 / 396 | 524 / 858 | 61.1% |
| rate10000_1 | 100 / 462 | 89 / 396 | 189 / 858 | 22.0% |
| rate10000_2 | 105 / 462 | 86 / 396 | 191 / 858 | 22.3% |
| rate10000_3 | 119 / 462 | 103 / 396 | 222 / 858 | 25.9% |
| rate10000_4 | 125 / 462 | 110 / 396 | 235 / 858 | 27.4% |
| rate10000_5 | 126 / 462 | 125 / 396 | 251 / 858 | 29.3% |
| rate2000 | 5 / 462 | 5 / 396 | 10 / 858 | 1.2% |
| rate500 | 1 / 462 | 1 / 396 | 2 / 858 | 0.2% |

## Two-process latency at 10,000 ticks/s (nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| md receive -> pipeline | 4,875 | 3,197 | 24,568 | 71,189 | 60,888..79,465 | 1,315,481 | 1,417,559..1,986,757 |
| feed handler | 4,875 | 30 | 70 | 111 | 101..120 | 241 | 331..81,679 |
| strategy | 4,875 | 80 | 211 | 371 | 331..391 | 651 | 1,473..27,814 |
| risk check | 858 | 70 | 130 | 171 | 170..181 | 8,246 | 301..23,636 |
| order send | 858 | 15,460 | 37,032 | 61,529 | 55,748..105,526 | 309,893 | 84,835..432,702 |
| tick-to-trade | 858 | 33,035 | 57,652 | 94,464 | 86,929..176,573 | 326,486 | 126,867..448,092 |
| order round trip | 858 | 61,820 | 101,958 | 162,636 | 146,606..231,060 | 435,127 | 244,687..555,432 |

