Medians of 3 runs per cell (min-max in brackets where it matters). SYNTHETIC instruments only, Zipf rates, 2 parents per instrument, 4 clients. Raw output: `raw/`, every run: `scaling.csv`.

Outside-load guard: 0 of 90 runs started with >= 10% CPU pressure from other processes and are left out of the medians.

Invariant check (ledger == OMS == risk, account totals, gross at approval <= limit): ok in all 90 runs.

### Unpaced: 500,000 updates as fast as possible

| instruments | mode | packets/s | orders/s | CPU cores | RSS after set-up (MB) | desk set-up per instrument (KB) | peak RSS (MB) | request ring high-water | ring full events |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | single thread | 867,825 [797,498-871,091] | 115 | 1.00 | 35.3 | 4,516 | 57.3 | 0 | 0 |
| 1 | 2 shards + risk | 782,778 [778,023-846,474] | 103 | 2.03 | 35.3 | 4,556 | 57.3 | 3 | 0 |
| 1 | 3 shards + risk | 751,973 [699,169-784,068] | 99 | 2.05 | 35.3 | 4,536 | 57.3 | 4 | 0 |
| 10 | single thread | 838,807 [781,458-841,852] | 1,107 | 0.99 | 36.7 | 591 | 57.4 | 0 | 0 |
| 10 | 2 shards + risk | 1,136,269 [1,026,406-1,200,407] | 1,500 | 2.46 | 36.7 | 594 | 57.5 | 17 | 0 |
| 10 | 3 shards + risk | 1,354,065 [703,182-1,497,803] | 1,642 | 2.85 | 36.7 | 596 | 57.4 | 14 | 0 |
| 50 | single thread | 827,758 [725,777-861,759] | 5,463 | 1.00 | 42.8 | 243 | 57.4 | 0 | 0 |
| 50 | 2 shards + risk | 945,724 [910,666-1,233,369] | 6,010 | 2.25 | 42.8 | 243 | 57.5 | 94 | 0 |
| 50 | 3 shards + risk | 1,493,642 [1,287,210-1,547,631] | 9,858 | 3.14 | 42.8 | 244 | 57.4 | 47 | 0 |
| 100 | single thread | 771,071 [750,905-796,046] | 10,178 | 1.00 | 50.3 | 199 | 57.4 | 0 | 0 |
| 100 | 2 shards + risk | 1,159,585 [1,099,054-1,176,847] | 15,307 | 2.64 | 50.3 | 199 | 57.6 | 102 | 0 |
| 100 | 3 shards + risk | 1,275,603 [1,127,699-1,469,023] | 16,838 | 3.02 | 50.5 | 200 | 57.5 | 94 | 0 |
| 500 | single thread | 547,658 [441,576-549,891] | 36,025 | 0.99 | 110.9 | 164 | 117.5 | 0 | 0 |
| 500 | 2 shards + risk | 848,123 [709,819-951,126] | 55,790 | 2.58 | 111.1 | 164 | 119.4 | 733 | 0 |
| 500 | 3 shards + risk | 1,190,200 [1,143,029-1,320,473] | 78,291 | 3.29 | 111.5 | 165 | 120.1 | 472 | 0 |

### Paced: 200,000 updates at 20,000 packets/s

Tick-to-send = from the packet's scheduled arrival to the child order handed to the exchange. Start delay = how late the packet was picked up versus its schedule (queueing in the shard). Fairness: spread of the per-instrument mean tick-to-send (instruments with >= 5 orders), and completion of the busiest vs the sparsest 10% of instruments.

| instruments | mode | t2t p50 (us) | p95 | p99 | max | start delay p99 (us) | risk queue wait p99 (us) | per-instrument mean t2t min / median / max (us) | busiest / sparsest 10% filled | Jain (completion) |
|---:|---|---:|---:|---:|---:|---:|---:|---|---|---:|
| 1 | single thread | 10.3 | 31.2 | 73.8 [30-76] | 74 | 202.5 | - | 13.3 / 13.3 / 13.3 | 100.0% / 100.0% | 1.000 |
| 1 | 2 shards + risk | 15.0 | 57.2 | 392.1 [167-1138] | 392 | 2131.3 | 154.9 | 38.3 / 38.3 / 38.3 | 100.0% / 100.0% | 1.000 |
| 1 | 3 shards + risk | 14.8 | 652.9 | 2195.0 [643-3443] | 2195 | 703.6 | 2127.1 | 116.4 / 116.4 / 116.4 | 100.0% / 100.0% | 1.000 |
| 10 | single thread | 6.5 | 31.3 | 122.8 [108-244] | 465 | 118.5 | - | 6.9 / 10.4 / 19.3 | 100.0% / 100.0% | 1.000 |
| 10 | 2 shards + risk | 7.9 | 1831.1 | 6295.8 [5640-37967] | 6680 | 3604.4 | 1906.4 | 126.0 / 344.7 / 412.2 | 100.0% / 100.0% | 1.000 |
| 10 | 3 shards + risk | 9.5 | 8175.1 | 22381.5 [21039-33613] | 52645 | 15168.8 | 8255.7 | 865.4 / 1006.2 / 3054.0 | 100.0% / 100.0% | 1.000 |
| 50 | single thread | 5.8 | 22.2 | 132.1 [77-338] | 1083 | 181.5 | - | 5.9 / 9.7 / 41.2 | 100.0% / 100.0% | 1.000 |
| 50 | 2 shards + risk | 9.2 | 2749.3 | 7404.1 [4033-14345] | 9467 | 7123.5 | 2226.9 | 131.9 / 373.3 / 638.9 | 100.0% / 100.0% | 1.000 |
| 50 | 3 shards + risk | 11.8 | 5656.1 | 8933.2 [4113-116097] | 12657 | 7086.4 | 7577.1 | 282.6 / 766.8 / 1247.9 | 100.0% / 100.0% | 1.000 |
| 100 | single thread | 6.5 | 27.7 | 350.5 [96-395] | 1785 | 134.2 | - | 5.7 / 12.6 / 79.9 | 100.0% / 100.0% | 1.000 |
| 100 | 2 shards + risk | 9.7 | 522.9 | 6223.0 [2969-10076] | 13831 | 3749.2 | 2134.7 | 10.3 / 158.6 / 716.5 | 100.0% / 100.0% | 1.000 |
| 100 | 3 shards + risk | 11.2 | 9929.0 | 28463.5 [19579-31107] | 35371 | 14610.1 | 13047.4 | 161.6 / 1254.5 / 2394.6 | 100.0% / 100.0% | 1.000 |
| 500 | single thread | 7.6 | 30.8 | 409.9 [340-453] | 5679 | 214.2 | - | 5.9 / 13.0 / 186.4 | 100.0% / 99.4% | 1.000 |
| 500 | 2 shards + risk | 10.6 | 2005.2 | 9504.4 [3759-17753] | 49402 | 9076.7 | 3161.4 | 11.4 / 313.2 / 2413.3 | 100.0% / 99.4% | 1.000 |
| 500 | 3 shards + risk | 12.3 | 4180.8 | 17055.9 [12272-38912] | 73796 | 17207.7 | 8024.4 | 24.9 / 668.7 / 3611.4 | 100.0% / 99.4% | 1.000 |
