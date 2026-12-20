"""Summarise results/phase6/scaling.csv (tools/phase6_scaling.sh) into results/phase6/summary.md.

Medians over the repetitions of each (run kind, mode, instrument count). Nothing is computed
that the CSV does not contain; every number traces back to a raw run in results/phase6/raw/.
"""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
src = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "results/phase6/scaling.csv"
dst = Path(sys.argv[2]) if len(sys.argv) > 2 else src.with_name("summary.md")

rows = list(csv.DictReader(open(src, newline="")))
# Outside-load guard (pressure.csv, written by phase6_scaling.sh before each run): a run that started
# with >= 10% CPU pressure from other processes is reported but left out of the medians.
pressure = {}
pfile = src.with_name("pressure.csv")
if pfile.exists():
    for p in csv.DictReader(open(pfile, newline="")):
        pressure[(p["label"], p["symbols"])] = int(p["idle_cpu_pressure_pct"])
disturbed = [r for r in rows if pressure.get((r["label"], r["symbols"]), 0) >= 10]
rows_all = rows
rows = [r for r in rows if r not in disturbed]
groups = defaultdict(list)
for r in rows:
    kind, tag, _rep = r["label"].split("_")
    groups[(kind, tag, int(r["symbols"]))].append(r)

def med(rs, key, scale=1.0):
    return statistics.median(float(r[key]) for r in rs) / scale

def rng(rs, key, scale=1.0):
    v = sorted(float(r[key]) / scale for r in rs)
    return v[0], v[-1]

MODES = [("st", "single thread"), ("mtk2", "2 shards + risk"), ("mtk3", "3 shards + risk")]
SYMS = sorted({k[2] for k in groups})
out = []
reps = max(len(v) for v in groups.values())
out.append(f"Medians of {reps} runs per cell (min-max in brackets where it matters). SYNTHETIC instruments only, "
           "Zipf rates, 2 parents per instrument, 4 clients. Raw output: `raw/`, every run: `scaling.csv`.\n")
fails = [r["label"] + f" n={r['symbols']}" for r in rows_all if r["invariants"] != "ok"]
out.append(f"Outside-load guard: {len(disturbed)} of {len(rows_all)} runs started with >= 10% CPU pressure from other "
           "processes and are left out of the medians" + (": " + ", ".join(r["label"] + " n=" + r["symbols"] for r in disturbed) if disturbed else "") + ".\n")
out.append(f"Invariant check (ledger == OMS == risk, account totals, gross at approval <= limit): "
           f"{'ok in all ' + str(len(rows_all)) + ' runs' if not fails else 'FAILED in ' + ', '.join(fails)}.\n")

out.append("### Unpaced: 500,000 updates as fast as possible\n")
out.append("| instruments | mode | packets/s | orders/s | CPU cores | RSS after set-up (MB) | desk set-up per instrument (KB) | peak RSS (MB) | request ring high-water | ring full events |")
out.append("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for n in SYMS:
    for tag, name in MODES:
        rs = groups.get(("unpaced", tag, n))
        if not rs:
            continue
        lo, hi = rng(rs, "packets_per_s")
        cores = statistics.median(float(r["cpu_s"]) / float(r["wall_s"]) for r in rs)
        setup_kb = statistics.median((float(r["rss_setup_kb"]) - float(r["rss_workload_kb"])) / max(1, int(r["instruments"])) for r in rs)
        orders = statistics.median(float(r["orders"]) / float(r["wall_s"]) for r in rs)
        out.append(f"| {n} | {name} | {med(rs, 'packets_per_s'):,.0f} [{lo:,.0f}-{hi:,.0f}] | {orders:,.0f} | {cores:.2f} | "
                   f"{med(rs, 'rss_setup_kb', 1024):.1f} | {setup_kb:,.0f} | {med(rs, 'hwm_kb', 1024):.1f} | "
                   f"{med(rs, 'req_high_water'):.0f} | {med(rs, 'req_full'):.0f} |")

out.append("\n### Paced: 200,000 updates at 20,000 packets/s\n")
out.append("Tick-to-send = from the packet's scheduled arrival to the child order handed to the exchange. "
           "Start delay = how late the packet was picked up versus its schedule (queueing in the shard). "
           "Fairness: spread of the per-instrument mean tick-to-send (instruments with >= 5 orders), and "
           "completion of the busiest vs the sparsest 10% of instruments.\n")
out.append("| instruments | mode | t2t p50 (us) | p95 | p99 | max | start delay p99 (us) | risk queue wait p99 (us) | per-instrument mean t2t min / median / max (us) | busiest / sparsest 10% filled | Jain (completion) |")
out.append("|---:|---|---:|---:|---:|---:|---:|---:|---|---|---:|")
for n in SYMS:
    for tag, name in MODES:
        rs = groups.get(("paced", tag, n))
        if not rs:
            continue
        lo, hi = rng(rs, "t2t_p99_ns", 1e3)
        rq = med(rs, "risk_wait_p99_ns", 1e3) if tag != "st" else None
        out.append(f"| {n} | {name} | {med(rs, 't2t_p50_ns', 1e3):.1f} | {med(rs, 't2t_p95_ns', 1e3):.1f} | "
                   f"{med(rs, 't2t_p99_ns', 1e3):.1f} [{lo:.0f}-{hi:.0f}] | {med(rs, 't2t_max_ns', 1e3):.0f} | "
                   f"{med(rs, 'delay_p99_ns', 1e3):.1f} | {'-' if rq is None else f'{rq:.1f}'} | "
                   f"{med(rs, 'inst_mean_min_ns', 1e3):.1f} / {med(rs, 'inst_mean_median_ns', 1e3):.1f} / {med(rs, 'inst_mean_max_ns', 1e3):.1f} | "
                   f"{med(rs, 'busy_pct'):.1f}% / {med(rs, 'sparse_pct'):.1f}% | {med(rs, 'jain'):.3f} |")

dst.write_text("\n".join(out) + "\n")
print(f"wrote {dst}")
