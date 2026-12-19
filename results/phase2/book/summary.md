# Baseline summary

```
date:      2026-12-19T08:23:34+00:00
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
fill model: book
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
tables DIFFER from the in-process run (see .diff)
```

## In-process latency (file feed, nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 30 | 31 | 31..31 | 71 | 151..20,289 |
| strategy | 4,875 | 30 | 50 | 70 | 60..70 | 131 | 311..16,371 |
| risk check | 858 | 30 | 30 | 31 | 31..40 | 70 | 50..151 |
| order send | 858 | 130 | 220 | 561 | 501..611 | 1,162 | 1,072..64,525 |
| tick-to-trade | 858 | 781 | 872 | 1,223 | 1,162..1,233 | 11,843 | 1,924..64,645 |
| order round trip | 858 | 160 | 251 | 621 | 561..682 | 1,934 | 1,513..64,615 |

### Release (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 20 | 30 | 31 | 31..40 | 70 | 270..5,941 |
| strategy | 4,875 | 30 | 50 | 70 | 60..80 | 160 | 601..17,624 |
| risk check | 858 | 20 | 30 | 40 | 31..50 | 90 | 60..170 |
| order send | 858 | 121 | 221 | 571 | 471..711 | 1,302 | 1,122..211,919 |
| tick-to-trade | 858 | 711 | 812 | 1,272 | 1,062..1,593 | 21,251 | 12,724..212,971 |
| order round trip | 858 | 150 | 260 | 651 | 501..942 | 1,884 | 1,453..212,090 |

### Debug (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| feed handler | 4,875 | 30 | 40 | 50 | 50..70 | 190 | 320..1,543 |
| strategy | 4,875 | 171 | 240 | 281 | 251..331 | 651 | 992..25,771 |
| risk check | 858 | 90 | 120 | 221 | 190..281 | 490 | 421..692 |
| order send | 858 | 841 | 1,242 | 1,894 | 1,673..2,565 | 4,969 | 4,349..33,004 |
| tick-to-trade | 858 | 7,234 | 9,118 | 11,362 | 10,771..17,604 | 48,936 | 16,863..139,900 |
| order round trip | 858 | 1,142 | 1,583 | 2,495 | 2,104..3,226 | 6,322 | 5,571..33,345 |

## Packet loss (5% random loss per line, 2,625 ticks)

| seed | one line: lost | A+B lines: lost |
|---:|---:|---:|
| 1 | 126 | 8 |
| 2 | 137 | 3 |
| 3 | 125 | 8 |

## Late fills vs replay rate (two processes, RelWithDebInfo)

| run | TWAP late | VWAP late | total | share |
|---|---:|---:|---:|---:|
| rate0 | 462 / 462 | 395 / 398 | 857 / 860 | 99.7% |
| rate20000 | 331 / 462 | 286 / 396 | 617 / 858 | 71.9% |
| rate10000_1 | 127 / 462 | 110 / 396 | 237 / 858 | 27.6% |
| rate10000_2 | 167 / 462 | 155 / 396 | 322 / 858 | 37.5% |
| rate10000_3 | 201 / 462 | 177 / 396 | 378 / 858 | 44.1% |
| rate10000_4 | 168 / 462 | 172 / 396 | 340 / 858 | 39.6% |
| rate10000_5 | 224 / 465 | 189 / 405 | 413 / 870 | 47.5% |
| rate2000 | 11 / 462 | 12 / 396 | 23 / 858 | 2.7% |
| rate500 | 0 / 462 | 0 / 396 | 0 / 858 | 0.0% |

## Two-process latency at 10,000 ticks/s (nanoseconds)

### RelWithDebInfo (5 runs)

| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |
|---|---:|---:|---:|---:|---:|---:|---:|
| md receive -> pipeline | 4,875 | 4,188 | 37,483 | 143,128 | 74,173..936,453 | 1,466,858 | 1,645,986..9,540,503 |
| feed handler | 4,875 | 30 | 80 | 130 | 120..190 | 471 | 792..34,527 |
| strategy | 4,875 | 80 | 230 | 391 | 381..461 | 1,683 | 21,712..226,705 |
| risk check | 858 | 80 | 130 | 180 | 160..361 | 661 | 331..29,858 |
| order send | 858 | 12,865 | 46,621 | 127,177 | 66,890..173,386 | 733,475 | 228,834..1,489,176 |
| tick-to-trade | 858 | 38,114 | 76,238 | 213,875 | 93,442..1,497,001 | 753,222 | 255,376..1,936,354 |
| order round trip | 858 | 65,167 | 121,926 | 374,016 | 196,977..1,081,215 | 772,420 | 497,266..1,508,419 |

