"""Upgrade Phase 7: summarise tools/phase7_compare.sh and check it independently.

For every run it recomputes, from the raw fills CSV and the bars CSV (not from the C++ metrics),
each day's filled quantity, average price, market VWAP, arrival price, costs, participation and
volume-tracking gap, and fails (exit 1) if any differs from what mini_oms wrote.
Compares the algos over the same days: those on which VWAP had history (every day but the first).

    python tools/phase7_summary.py [RUNS_DIR] [DATA_CSV]
"""
import csv
import statistics
import sys
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUNS = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "results/phase7/runs"
DATA = Path(sys.argv[2]) if len(sys.argv) > 2 else ROOT / "data/RELIANCE_1m.csv"
START, END, SLICE, PARENT = 9 * 3600 + 30 * 60, 15 * 3600, 300, 5000
IST = 19800


def paise(s):
    return int((Decimal(s) * 100).to_integral_value())


def sec_of_day(ts_ns):
    return (ts_ns // 1_000_000_000 + IST) % 86400


def ist_date(ts_ns):
    import datetime
    return datetime.datetime.utcfromtimestamp(ts_ns // 1_000_000_000 + IST).strftime("%Y-%m-%d")


def load_days(shift_ns):
    days = defaultdict(list)  # date -> [(sec, close, volume)]
    with open(DATA) as f:
        for r in csv.DictReader(f):
            ts = int(r["ts_ns"]) + shift_ns
            days[ist_date(ts)].append((sec_of_day(ts), paise(r["close"]), int(r["volume"])))
    return days


def cost_bps(avg, bench):  # buy side: + = paid more than the benchmark
    return (avg - bench) * 10_000.0 / bench


def recompute(fills, bars):
    win = [(s, px, v) for s, px, v in bars if START <= s < END]
    vol = sum(v for _, _, v in win)
    vwap = (sum(px * v for _, px, v in win) + vol // 2) // vol
    arrival = win[0][1]  # mid of a close +- 5 paise quote = the close
    qty = sum(q for _, q, _ in fills)
    out = {"filled": qty, "vol": vol}
    if qty:
        avg = (sum(q * px for _, q, px in fills) + qty // 2) // qty
        out.update(avg=avg, vs_vwap=cost_bps(avg, vwap), vs_arr=cost_bps(avg, arrival))
    out["part"] = 100.0 * qty / (vol + qty)
    # Implementation shortfall vs arrival, unfilled shares charged at the window's last price
    # (the cost of not finishing): an algo cannot look cheap by not trading.
    last = win[-1][1]
    out["is"] = (sum(q * (px - arrival) for _, q, px in fills) + (PARENT - qty) * (last - arrival)) \
        * 10_000.0 / (PARENT * arrival)
    n = -(-(END - START) // SLICE)
    mkt, ours = [0] * n, [0] * n
    for s, _, v in win:
        mkt[(s - START) // SLICE] += v
    for s, q, _ in fills:
        if START <= s < END:
            ours[(s - START) // SLICE] += q
    gap, cm, co = 0.0, 0, 0
    for i in range(n):
        cm += mkt[i]
        co += ours[i]
        gap += abs(cm / vol - co / PARENT)
    out["gap"] = 100.0 * gap / n
    return out


def main():
    problems, checked = [], 0
    table = defaultdict(dict)  # scenario -> algo -> rows
    days_close, days_open = load_days(60_000_000_000), load_days(0)
    for mfile in sorted(RUNS.glob("*/*/algo_metrics.csv")):
        scen, algo = mfile.parent.parent.name, mfile.parent.name
        stdout = (mfile.parent / "stdout.txt").read_text()
        days = days_open if "open_stamp" in scen else days_close
        fills = defaultdict(list)
        with open(mfile.parent / f"fills_{algo}.csv") as f:
            for r in csv.DictReader(f):
                ts = int(r["ts_ns"])
                fills[r["date"]].append((sec_of_day(ts), int(r["qty"]), paise(r["px"])))
        rows = list(csv.DictReader(open(mfile)))
        for r in rows:
            d = r["date"]
            c = recompute(fills[d], days[d])
            checked += 1
            ok = int(r["filled_qty"]) == c["filled"] and int(r["window_volume"]) == c["vol"]
            ok &= abs(float(r["participation_pct"]) - c["part"]) < 1e-3
            ok &= abs(float(r["tracking_gap_pct"]) - c["gap"]) < 0.01
            if c["filled"]:
                ok &= abs(float(r["cost_vs_vwap_bps"]) - c["vs_vwap"]) < 0.01
                ok &= abs(float(r["cost_vs_arrival_bps"]) - c["vs_arr"]) < 0.01
            if not ok:
                problems.append(f"{scen}/{algo} {d}: C++ {dict(r)} vs recomputed {c}")
        for r in rows:
            r["is_bps"] = recompute(fills[r["date"]], days[r["date"]])["is"]
        table[scen][algo] = (rows, "native" in stdout)
    common = {r["date"] for r in table["base"]["vwap"][0]}

    def line(scen, algo, rows):
        rs = [r for r in rows if r["date"] in common]
        n = len(rs)
        priced = [r for r in rs if r["cost_vs_vwap_bps"]]
        vw = [float(r["cost_vs_vwap_bps"]) for r in priced]
        ar = [float(r["cost_vs_arrival_bps"]) for r in priced]
        filled = sum(int(r["filled_qty"]) for r in rs)
        resting = sum(int(r["resting_qty"]) for r in rs)
        mean = lambda xs: sum(xs) / len(xs) if xs else float("nan")
        sd = lambda xs: statistics.stdev(xs) if len(xs) > 1 else 0.0
        return (f"| {scen} | {algo} | {n} | {mean([float(r['completion_pct']) for r in rs]):.1f}% | "
                f"{mean(vw):+.1f} ({sd(vw):.1f}) | {mean(ar):+.1f} ({sd(ar):.1f}) | "
                f"{mean([r['is_bps'] for r in rs]):+.1f} | "
                f"{mean([float(r['participation_pct']) for r in rs]):.4f}% | "
                f"{mean([int(r['orders']) for r in rs]):.0f} | {mean([int(r['fills']) for r in rs]):.0f} | "
                f"{(100.0 * resting / filled) if filled else 0:.0f}% | "
                f"{mean([float(r['tracking_gap_pct']) for r in rs]):.1f} | "
                f"{mean([int(r['replace_requests']) for r in rs]):.0f} / {mean([int(r['cancel_requests']) for r in rs]):.0f} |")

    out = ["# Phase 7 strategy comparison (generated by tools/phase7_summary.py)", "",
           f"Days compared: {len(common)} ({min(common)} to {max(common)}), the days VWAP had history for. "
           f"Parent: buy {PARENT} shares, 09:30-15:00 IST. Each algo ran alone (own process, own book).",
           "Costs in basis points, mean (sample sd) over the days; + = paid more than the benchmark.",
           "vs VWAP / vs arrival: filled shares only. Shortfall incl. unfilled: vs arrival over the whole parent, "
           "unfilled shares charged at the window's last price (computed here, not by mini_oms).", "",
           "| scenario | algo | days | completion | vs VWAP bp | vs arrival bp | shortfall incl. unfilled bp | participation | orders | fills | resting | track gap pp | replaces / cancels |",
           "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    order = ["base"] + sorted(s for s in table if s != "base")
    for scen in order:
        for algo in ["twap", "vwap", "pov", "iceberg", "passive"]:
            if algo in table[scen]:
                out.append(line(scen, algo, table[scen][algo][0]))
    out += ["", f"Independent check: {checked} algo-days recomputed from fills_*.csv and {DATA.name}: "
            + ("all match." if not problems else f"{len(problems)} MISMATCH(ES).")]
    (RUNS.parent / "summary.md").write_text("\n".join(out) + "\n", encoding="utf-8")
    print("\n".join(out))
    for p in problems[:10]:
        print("MISMATCH", p)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
