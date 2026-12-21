"""Upgrade Phase 8: transaction cost analysis (TCA) and backtesting for mini_oms.

    python tools/tca.py all       # prepare + run + analyze
    python tools/tca.py prepare   # write scenario bar files and the run plan (results/phase8/runs.sh)
    python tools/tca.py run       # run every (scenario, algo) through the C++ simulator (WSL on Windows)
    python tools/tca.py analyze   # reconcile against the C++ logs, compute TCA, statistics, charts
    options: --config tools/tca_config.json  --out results/phase8

What is observed and what is modelled
  OBSERVED  data/RELIANCE_1m.csv: one-minute bars (open/high/low/close, volume) for 7 days.
  MODELLED  everything else, set in tools/tca_config.json and named in every output:
            the bid/ask quotes (close +- a half spread), the order book depth, partial fills,
            order latency (in bars), market impact, passive queue position, fees, and every
            scenario other than "historical" (made by transforming the observed bars).

Walk-forward: the C++ VWAP profile and the POV rate (--pov-rate-bps 0) are built from EARLIER
days only. This script recomputes both from earlier days and fails if the C++ differs, and reruns
the historical scenario with its last day removed to show earlier days do not change.

Exit status: 0 if every reconciliation check passed, 1 otherwise.
"""
import argparse
import copy
import csv
import datetime as dt
import itertools
import json
import math
import os
import shutil
import subprocess
import sys
import zlib
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
IST = 19_800          # seconds east of UTC
BAR_NS = 60_000_000_000
ALGOS = ["twap", "vwap", "pov", "iceberg", "passive"]
# Categorical slots 1-5 of the reference palette, fixed per algo (never re-ordered by rank).
COLORS = {"twap": "#257de0", "vwap": "#f47230", "pov": "#00b894", "iceberg": "#f2a600", "passive": "#ee7fac"}
INK, INK2, GRID = "#191919", "#666666", "#e5e5e5"


# ---------------------------------------------------------------- configuration

def deep_merge(base, over):
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        out[k] = deep_merge(out.get(k, {}), v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def hhmm(s):
    h, m = s.split(":")
    return int(h) * 3600 + int(m) * 60


class Experiment:
    """One run configuration: a scenario's bars plus the model settings and parent order."""

    def __init__(self, name, kind, cfg, spec):
        self.name, self.kind = name, kind            # kind: scenario | sensitivity | check
        self.about = spec.get("about", "")
        self.models = deep_merge(cfg["models"], spec.get("models"))
        self.parent = deep_merge(cfg["parent"], spec.get("parent"))
        self.extra = list(spec.get("strategy_args_extra", []))
        self.data = spec.get("data")                  # bars file, relative to ROOT
        self.observed = spec.get("observed", False)

    @property
    def start(self):
        return hhmm(self.parent["start"])

    @property
    def end(self):
        return hhmm(self.parent["end"])

    def args(self, cfg, algo):
        p, m = self.parent, self.models
        a = ["--algo", algo, "--side", p["side"], "--qty", str(p["qty"]), "--start", p["start"],
             "--end", p["end"], "--slice-min", str(p["slice_min"]), "--max-child", str(p["max_child"])]
        a += cfg["strategy_args"] + self.extra
        a += ["--orders", "sim", "--fill-model", "book",
              "--half-spread", str(m["spread"]["half_spread_paise"]),
              "--spread-range-pct", str(m["spread"]["range_pct"]),
              "--depth-levels", str(m["liquidity"]["depth_levels"]),
              "--depth-bps", str(m["liquidity"]["depth_bps"]),
              "--depth-min", str(m["liquidity"]["depth_min"]),
              "--order-delay-ticks", str(m["latency"]["order_delay_ticks"]),
              "--impact-bps", str(m["impact"]["bps_per_pct"]),
              "--impact-decay-pct", str(m["impact"]["decay_pct"]),
              "--passive-fill", m["passive"]["rule"],
              "--touch-fill-pct", str(m["passive"]["touch_fill_pct"])]
        return a

    def model_text(self):
        m = self.models
        return (f"half spread {m['spread']['half_spread_paise']}p"
                + (f" (>= {m['spread']['range_pct']}% of half the bar range)" if m['spread']['range_pct'] else "")
                + f"; depth {m['liquidity']['depth_levels']} lvls x {m['liquidity']['depth_bps'] / 100:g}% bar vol"
                  f" (min {m['liquidity']['depth_min']})"
                + f"; delay {m['latency']['order_delay_ticks']} bar(s)"
                + f"; impact {m['impact']['bps_per_pct']} bp/1% of bar vol, decay {m['impact']['decay_pct']}%"
                + f"; passive '{m['passive']['rule']}'"
                + (f", touch fill {m['passive']['touch_fill_pct']}%" if m['passive']['rule'] == "through" else ""))


def experiments(cfg, out):
    ex = []
    for name, spec in cfg["scenarios"].items():
        spec = dict(spec)
        spec["data"] = cfg["data"] if name == "historical" else rel(out / "scenarios" / f"{name}.csv")
        spec["observed"] = name == "historical"
        ex.append(Experiment(name, "scenario", cfg, spec))
    hist = cfg["scenarios"]["historical"]
    for name, spec in cfg.get("sensitivity", {}).items():
        if name.startswith("_"):
            continue
        spec = dict(spec, data=cfg["data"], observed=True, about=spec.get("_about", ""))
        ex.append(Experiment(name, "sensitivity", cfg, spec))
    # checks: walk-forward truncation, and a repeat run for determinism
    ex.append(Experiment("check_truncated", "check", cfg,
                         dict(hist, data=rel(out / "scenarios" / "historical_truncated.csv"), observed=True)))
    ex.append(Experiment("check_repeat", "check", cfg, dict(hist, data=cfg["data"], observed=True)))
    return ex


def rel(p):
    return Path(p).resolve().relative_to(ROOT).as_posix()


# ---------------------------------------------------------------- bars

def paise(s):
    return int((Decimal(s) * 100).to_integral_value())


def ist(ts_ns):
    return dt.datetime.fromtimestamp(ts_ns // 1_000_000_000 + IST, dt.timezone.utc)


def ist_date(ts_ns):
    return ist(ts_ns).strftime("%Y-%m-%d")


def sec_of_day(ts_ns):
    return (ts_ns // 1_000_000_000 + IST) % 86_400


def load_bars(path):
    """{date: [ {ts, o, h, l, c, v} ]} in file order; prices in paise."""
    days = defaultdict(list)
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            ts = int(r["ts_ns"])
            days[ist_date(ts)].append(dict(ts=ts, o=paise(r["open"]), h=paise(r["high"]), l=paise(r["low"]),
                                           c=paise(r["close"]), v=int(r["volume"])))
    return dict(days)


def write_bars(path, days):
    path.parent.mkdir(parents=True, exist_ok=True)
    rs = lambda p: f"{p // 100}.{p % 100:02d}"
    with open(path, "w", newline="\n") as f:
        f.write("ts_ns,datetime,open,high,low,close,volume\n")
        for d in sorted(days):
            for b in days[d]:
                f.write(f"{b['ts']},{ist(b['ts']).strftime('%Y-%m-%d %H:%M:%S')},{rs(b['o'])},{rs(b['h'])},"
                        f"{rs(b['l'])},{rs(b['c'])},{b['v']}\n")


def to_grid(x, tick=5):
    return int(round(x / tick)) * tick


def check_bars(days, tick=5):
    """Raises if any bar breaks OHLC order, the price grid or has negative volume."""
    for d, bars in days.items():
        for b in bars:
            if not (b["l"] <= min(b["o"], b["c"]) and max(b["o"], b["c"]) <= b["h"] and b["l"] > 0):
                raise ValueError(f"{d} {b}: OHLC order broken")
            if any(b[k] % tick for k in "ohlc") or b["v"] < 0:
                raise ValueError(f"{d} {b}: off the {tick}-paise grid or negative volume")


# ---------------------------------------------------------------- scenarios (SYNTHETIC)

def transform_day(bars, drift=None, vol_mult=1.0):
    """Log-price transform of one day. Each bar's prices are split into a straight-line trend
    (first open to last close) and the deviation from it; the deviation is scaled by vol_mult and
    the trend replaced by `drift` (a fractional day return, e.g. 0.015), or kept if None.
    Monotone per bar, so high >= open/close >= low survives (and survives rounding)."""
    n = len(bars)
    lo0 = math.log(bars[0]["o"])
    g = math.log(bars[-1]["c"]) - lo0
    g2 = g if drift is None else math.log1p(drift)
    out = []
    for i, b in enumerate(bars):
        tau = lo0 + g * (i + 0.5) / n
        tau2 = lo0 + g2 * (i + 0.5) / n
        nb = dict(b)
        for k in "ohlc":
            nb[k] = to_grid(math.exp(tau2 + vol_mult * (math.log(b[k]) - tau)))
        out.append(nb)
    return out


def spike_day(bars, rng, start, end, spikes, width, mult):
    s = [sec_of_day(b["ts"] + BAR_NS) for b in bars]            # tick time (close stamp)
    ok = [i for i in range(len(bars) - width) if start <= s[i] and s[i + width - 1] < end]
    out = [dict(b) for b in bars]
    for i0 in rng.choice(ok, size=spikes, replace=False):
        for i in range(i0, i0 + width):
            out[i]["v"] = int(out[i]["v"] * mult)
    return out


def bootstrap_days(real, n_days, rng, block=15):
    """Synthetic days: a random real day's volume curve, and the price path built from 15-minute
    blocks of bar returns, each block taken from a random real day at the same time of day.
    Resampled from 7 days: NOT new independent information."""
    src = [real[d] for d in sorted(real)]
    n = len(src[0])
    if any(len(b) != n for b in src):
        raise ValueError("bootstrap needs days with the same number of bars")
    day0 = dt.date(2031, 1, 6)      # far-future Mondays: cannot be mistaken for recorded dates
    out, prev = {}, src[-1][-1]["c"]
    d = day0
    for _ in range(n_days):
        while d.weekday() >= 5:
            d += dt.timedelta(days=1)
        vol_src = src[rng.integers(len(src))]
        base_ts = int(dt.datetime(d.year, d.month, d.day, 9, 15, tzinfo=dt.timezone.utc).timestamp() - IST) \
            * 1_000_000_000
        bars = []
        for b0 in range(0, n, block):
            s = src[rng.integers(len(src))]
            for i in range(b0, min(b0 + block, n)):
                ref = s[i - 1]["c"] if i > 0 else s[0]["o"]
                nb = {k: to_grid(prev * s[i][k] / ref) for k in "ohlc"}
                nb["ts"], nb["v"] = base_ts + i * BAR_NS, vol_src[i]["v"]
                bars.append(nb)
                prev = nb["c"]
        out[d.isoformat()] = bars
        d += dt.timedelta(days=1)
    return out


def make_scenario(name, spec, real, seed, start, end):
    rng = np.random.default_rng([seed, zlib.crc32(name.encode())])
    if spec.get("bootstrap_days"):
        return bootstrap_days(real, spec["bootstrap_days"], rng)
    out = {}
    for d in sorted(real):
        bars = real[d]
        if spec.get("detrend") or spec.get("vol_mult"):
            drift = spec.get("drift_pct_per_day", 0.0) / 100 if spec.get("detrend") else None
            bars = transform_day(bars, drift, spec.get("vol_mult", 1.0))
        if spec.get("volume_mult"):
            bars = [dict(b, v=int(round(b["v"] * spec["volume_mult"]))) for b in bars]
        if spec.get("spikes_per_day"):
            bars = spike_day(bars, rng, start, end, spec["spikes_per_day"], spec["spike_bars"], spec["spike_mult"])
        out[d] = bars
    return out


# ---------------------------------------------------------------- run plan (C++)

RUNS_SH = r"""#!/usr/bin/env bash
# Generated by tools/tca.py prepare. Runs every (experiment, algo) through mini_oms.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/__UP__" && pwd)
BIN=$ROOT/__BIN__
cd "$ROOT"
if [ ! -x "$BIN" ] || [ -n "$(find src include -newer "$BIN" -print -quit)" ]; then
  cmake -S "$ROOT" -B "$ROOT/__BUILD__" -DCMAKE_BUILD_TYPE=Release >/dev/null && cmake --build "$ROOT/__BUILD__" -j4 --target mini_oms >/dev/null || exit 2
fi
run_one() {  # dest data args...
  local dest=$1 data=$2; shift 2
  local w; w=$(mktemp -d); mkdir -p "$w/results" "$ROOT/$dest"
  (cd "$w" && "$BIN" --data "$ROOT/$data" "$@" > "$ROOT/$dest/stdout.txt" 2>&1); echo $? > "$ROOT/$dest/exit.txt"
  cp "$w"/results/*.csv "$ROOT/$dest/" 2>/dev/null; rm -rf "$w"
}
export -f run_one; export ROOT BIN
xargs -P 4 -L 1 bash -c 'run_one "$@"' _ < "$ROOT/__OUT__/jobs.txt"
# Latency samples: one serial run per algo (parallel runs would distort the clock readings).
while read -r line; do eval "run_one $line"; done < "$ROOT/__OUT__/latency_jobs.txt"
echo DONE
"""


def prepare(cfg, out):
    real = load_bars(ROOT / cfg["data"])
    exps = experiments(cfg, out)
    hist = next(e for e in exps if e.name == "historical")
    (out / "scenarios").mkdir(parents=True, exist_ok=True)
    for name, spec in cfg["scenarios"].items():
        if name == "historical":
            continue
        days = make_scenario(name, spec, real, cfg["seed"], hist.start, hist.end)
        check_bars(days)
        write_bars(out / "scenarios" / f"{name}.csv", days)
    trunc = {d: real[d] for d in sorted(real)[:-1]}
    write_bars(out / "scenarios" / "historical_truncated.csv", trunc)
    jobs, lat = [], []
    q = lambda xs: " ".join(f"'{x}'" for x in xs)
    for e in exps:
        for algo in cfg["algos"]:
            jobs.append(q([rel(out / "runs" / e.name / algo), e.data] + e.args(cfg, algo)))
    for algo in cfg["algos"]:
        lat.append(q([rel(out / "latency" / algo), hist.data] + hist.args(cfg, algo)
                     + ["--latency", "--latency-samples", "results/latency_samples.csv"]))
    (out / "jobs.txt").write_text("\n".join(jobs) + "\n", newline="\n")
    (out / "latency_jobs.txt").write_text("\n".join(lat) + "\n", newline="\n")
    binary = cfg["binary"]
    sh = RUNS_SH.replace("__BIN__", binary).replace("__BUILD__", str(Path(binary).parent.as_posix())) \
        .replace("__OUT__", rel(out)) \
        .replace("__UP__", "/".join([".."] * len(Path(rel(out)).parts)))  # runs.sh lives in out/
    (out / "runs.sh").write_text(sh, newline="\n")
    print(f"prepared {len(jobs)} runs + {len(lat)} latency runs in {rel(out)}")


def run(cfg, out):
    for d in ("runs", "latency"):
        shutil.rmtree(out / d, ignore_errors=True)
    script = rel(out / "runs.sh")
    if os.name == "posix":
        cmd = ["bash", script]
    else:  # Windows: the C++ builds and runs in WSL
        drive, tail = str(ROOT)[0].lower(), str(ROOT)[2:].replace("\\", "/")
        cmd = ["wsl", "-d", os.environ.get("TCA_WSL_DISTRO", "Ubuntu"), "--cd", f"/mnt/{drive}{tail}",
               "--", "bash", script]
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    tail = (r.stdout + r.stderr).replace("\0", "").strip()
    if r.returncode != 0 or not tail.endswith("DONE"):
        sys.exit(f"run failed ({r.returncode}): {tail[-2000:]}")
    print("runs finished")


# ---------------------------------------------------------------- C++ outputs

def read_csv(path):
    if not path.exists():
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


class RunOut:
    def __init__(self, d, algo):
        self.dir, self.algo = d, algo
        self.exit = int((d / "exit.txt").read_text().strip()) if (d / "exit.txt").exists() else -1
        self.metrics = {r["date"]: r for r in read_csv(d / "algo_metrics.csv")}
        self.fills = defaultdict(list)       # date -> [(ts, order_id, qty, px)]
        for r in read_csv(d / f"fills_{algo}.csv"):
            self.fills[r["date"]].append((int(r["ts_ns"]), int(r["order_id"]), int(r["qty"]), paise(r["px"])))
        self.orders = defaultdict(list)
        for r in read_csv(d / f"orders_{algo}.csv"):
            self.orders[r["date"]].append(r)
        self.schedule = defaultdict(list)    # date -> [(start_sec, cum_qty)]
        for r in read_csv(d / f"schedule_{algo}.csv"):
            self.schedule[r["date"]].append((int(r["start_sec"]), int(r["cum_qty"])))
        self.stdout = (d / "stdout.txt").read_text(errors="replace") if (d / "stdout.txt").exists() else ""


# ---------------------------------------------------------------- independent recomputation

class Day:
    """One day's market data as the C++ sees it: ticks at bar close, quotes close +- half spread."""

    def __init__(self, bars, models, start, end):
        sp = models["spread"]
        self.ticks = []
        for b in bars:
            half = sp["half_spread_paise"]
            if sp["range_pct"]:
                half = max(half, -(-((b["h"] - b["l"]) * sp["range_pct"] // 200) // 5) * 5)
            ts = b["ts"] + BAR_NS
            self.ticks.append((ts, sec_of_day(ts), b["c"], b["v"], half))
        self.ts = [t[0] for t in self.ticks]
        self.win = [t for t in self.ticks if start <= t[1] < end]
        self.vol = sum(t[3] for t in self.win)
        self.vwap = (sum(t[2] * t[3] for t in self.win) + self.vol // 2) // self.vol if self.vol else 0
        self.arrival = self.win[0][2] if self.win else 0
        self.last = self.win[-1][2] if self.win else 0

    def tick_at(self, ts):
        import bisect
        i = bisect.bisect_right(self.ts, ts) - 1
        return self.ticks[max(i, 0)]


def bucket_volumes(day, start, end, slice_sec):
    n = -(-(end - start) // slice_sec)
    v = [0] * n
    for _, s, _, vol, _ in day.ticks:
        if start <= s < end:
            v[(s - start) // slice_sec] += vol
    return v


def schedule(parent, start, slice_sec, weights):
    total, cum, out = sum(weights), 0, []
    for i, w in enumerate(weights):
        cum += w
        out.append((start + i * slice_sec, parent * cum // total))
    return out


def walk_forward_schedule(algo, history, e):
    """The schedule the C++ should have used, from EARLIER days only (Sum profile, lookback all)."""
    st, en, sl, q = e.start, e.end, e.parent["slice_min"] * 60, e.parent["qty"]
    n = -(-(en - st) // sl)
    if algo in ("twap", "passive"):
        return schedule(q, st, sl, [1] * n)
    if algo == "vwap":
        w = [0] * n
        for h in history:
            for i, x in enumerate(bucket_volumes(h, st, en, sl)):
                w[i] += x
        return schedule(q, st, sl, w) if sum(w) else None
    return None


def walk_forward_pov_rate(history, qty):
    vols = sorted(h.vol for h in history if h.vol > 0)
    if not vols:
        return None
    m = len(vols)
    med = vols[m // 2] if m % 2 else (vols[m // 2 - 1] + vols[m // 2]) // 2
    den = med + qty
    return min(max((qty * 10_000 + den - 1) // den, 1), 9_999)


def fees_paise(notional, side, f):
    """Illustrative charges on traded value (an ASSUMPTION, see tools/tca_config.json)."""
    b = f["brokerage_bps"]
    ex = f["exchange_txn_bps"] + f["sebi_bps"]
    stt = f["stt_buy_bps"] if side == "buy" else f["stt_sell_bps"]
    stamp = f["stamp_buy_bps"] if side == "buy" else 0.0
    gst = f["gst_pct_on_brokerage_and_charges"] / 100 * (b + ex)
    return notional * (b + ex + stt + stamp + gst) / 10_000


def tca_day(algo, day, fills, orders, sched, e, cfg, pov_rate):
    """Every TCA metric for one algo-day, from the raw fills/orders and the bars only."""
    side = e.parent["side"]
    sgn = 1 if side == "buy" else -1
    P = e.parent["qty"]
    st, en, sl = e.start, e.end, e.parent["slice_min"] * 60
    qty = sum(f[2] for f in fills)
    notional = sum(f[2] * f[3] for f in fills)
    r = dict(filled=qty, completion=100.0 * qty / P, vol=day.vol, vwap=day.vwap, arrival=day.arrival)
    bps = lambda num, den: num * 10_000.0 / den if den else float("nan")
    if qty:
        avg = (notional + qty // 2) // qty
        r.update(avg=avg, vs_vwap=sgn * bps(avg - day.vwap, day.vwap), vs_arrival=sgn * bps(avg - day.arrival, day.arrival))
    else:
        r.update(avg=None, vs_vwap=float("nan"), vs_arrival=float("nan"))
    # Implementation shortfall vs arrival over the WHOLE parent; unfilled shares charged at the
    # window's last price (opportunity cost), so not trading is not free.
    exec_cost = sgn * sum(f[2] * (f[3] - day.arrival) for f in fills)
    opp_cost = sgn * (P - qty) * (day.last - day.arrival)
    paper = P * day.arrival
    fee = fees_paise(notional, side, cfg["fees"])
    r.update(is_exec=bps(exec_cost, paper), is_opp=bps(opp_cost, paper), is_total=bps(exec_cost + opp_cost, paper),
             fees=bps(fee, paper), is_with_fees=bps(exec_cost + opp_cost + fee, paper))
    # Cost decomposition against the modelled quote when the ORDER WAS CREATED (the decision).
    # (Against the fill's own tick a passive buy looks aggressive: it fills on the bar the market
    # trades down through it, whose mid is already below the limit. That is adverse selection.)
    created = {int(o["order_id"]): int(o["created_ts_ns"]) for o in orders}
    spread_c = impact_c = maker_q = 0.0
    mid_notional = 0
    for ts, oid, q, px in fills:
        _, _, mid, _, half = day.tick_at(created.get(oid, ts))
        edge = sgn * (px - mid)
        mid_notional += q * mid
        if edge > -half:            # paid more than the bid: crossed (or the book moved first)
            spread_c += q * half
            impact_c += q * (edge - half)
        else:                       # at or better than the decision bid: a passive fill
            spread_c -= q * half
            impact_c += q * (edge + half)
            maker_q += q
    r.update(spread_cost=bps(spread_c, mid_notional), depth_impact_cost=bps(impact_c, mid_notional),
             maker_pct=100.0 * maker_q / qty if qty else 0.0)
    r["participation"] = 100.0 * qty / (day.vol + qty) if day.vol + qty else 0.0
    # Volume tracking gap (as mini_oms): mean |cum market share - cum own share| over the buckets
    n = -(-(en - st) // sl)
    mkt, ours = bucket_volumes(day, st, en, sl), [0] * n
    for ts, _, q, _ in fills:
        s = sec_of_day(ts)
        if st <= s < en:
            ours[(s - st) // sl] += q
    gap, cm, co = 0.0, 0, 0
    cum_ours = []
    for i in range(n):
        cm += mkt[i]
        co += ours[i]
        cum_ours.append(co)
        gap += abs(cm / day.vol - co / P) if day.vol else 0
    r["tracking_gap"] = 100.0 * gap / n
    # Schedule tracking error vs the algo's OWN target, sampled at bucket ends (pp of parent, RMS)
    target = None
    if sched:
        target = [c for _, c in sched]
    elif algo == "pov" and pov_rate:
        ext = list(itertools.accumulate(mkt))
        target = [min(P, x * pov_rate // (10_000 - pov_rate)) for x in ext]
    if target:
        err = [(cum_ours[i] - target[i]) / P * 100 for i in range(n)]
        r["sched_rmse"] = math.sqrt(sum(x * x for x in err) / n)
        r["sched_max_behind"] = -min(min(err), 0.0)
    else:
        r["sched_rmse"] = r["sched_max_behind"] = float("nan")
    r["target"], r["cum_ours"], r["mkt_buckets"] = target, cum_ours, mkt
    # Fill and rejection statistics from the order log
    status = defaultdict(int)
    child_qty = 0
    for o in orders:
        status[o["status"]] += 1
        child_qty += int(o["qty"])
    r.update(orders=len(orders), fills=len(fills), rejected=status.get("REJECTED", 0),
             cancelled=status.get("CANCELLED", 0), filled_orders=status.get("FILLED", 0),
             fill_ratio=100.0 * qty / child_qty if child_qty else 0.0, statuses=dict(status))
    return r


# ---------------------------------------------------------------- reconciliation

class Recon:
    def __init__(self):
        self.checks, self.problems = 0, []

    def check(self, ok, msg):
        self.checks += 1
        if not ok:
            self.problems.append(msg)


def close(a, b, tol):
    return (math.isnan(a) and math.isnan(b)) or abs(a - b) <= tol


def reconcile_run(rec, e, algo, ro, days, rows):
    where = f"{e.name}/{algo}"
    rec.check(ro.exit == 0, f"{where}: mini_oms exit {ro.exit}")
    for d, m in ro.metrics.items():
        r = rows[d]
        w = f"{where} {d}"
        rec.check(int(m["filled_qty"]) == r["filled"], f"{w}: filled {m['filled_qty']} vs {r['filled']}")
        rec.check(int(m["window_volume"]) == r["vol"], f"{w}: window volume")
        rec.check(int(m["fills"]) == r["fills"], f"{w}: fills {m['fills']} vs {r['fills']}")
        rec.check(int(m["orders"]) == r["orders"], f"{w}: orders {m['orders']} vs {r['orders']}")
        rec.check(r["filled"] <= e.parent["qty"], f"{w}: over-filled {r['filled']}")
        rec.check(close(float(m["participation_pct"]), r["participation"], 1e-3), f"{w}: participation")
        rec.check(close(float(m["tracking_gap_pct"]), r["tracking_gap"], 0.01), f"{w}: tracking gap")
        if r["filled"]:
            rec.check(close(float(m["cost_vs_vwap_bps"]), r["vs_vwap"], 0.01), f"{w}: vs VWAP {m['cost_vs_vwap_bps']} vs {r['vs_vwap']:.4f}")
            rec.check(close(float(m["cost_vs_arrival_bps"]), r["vs_arrival"], 0.01), f"{w}: vs arrival")
        # every order's cumulative quantity and notional equal the sum of its fills
        per = defaultdict(lambda: [0, 0])
        for _, oid, q, px in ro.fills[d]:
            per[oid][0] += q
            per[oid][1] += q * px
        for o in ro.orders[d]:
            oid = int(o["order_id"])
            rec.check(per[oid][0] == int(o["cum_qty"]) and per[oid][1] == int(o["cum_notional_paise"]),
                      f"{w}: order {oid} cum {o['cum_qty']}/{o['cum_notional_paise']} vs fills {per[oid]}")
            rec.check(int(o["cum_qty"]) <= int(o["qty"]), f"{w}: order {oid} over-filled")
        rec.check(set(per) <= {int(o["order_id"]) for o in ro.orders[d]}, f"{w}: fill for an unknown order")
    # walk-forward: schedules and the POV rate from earlier days only
    order = sorted(days)
    for d in ro.metrics:
        hist = [days[x] for x in order[:order.index(d)]]
        if algo in ("twap", "vwap", "passive"):
            want = walk_forward_schedule(algo, hist, e)
            rec.check(ro.schedule.get(d) == want, f"{where} {d}: schedule differs from the walk-forward recompute")
        if algo == "pov":
            want = walk_forward_pov_rate(hist, e.parent["qty"])
            rec.check(int(ro.metrics[d]["pov_rate_bps"]) == want, f"{where} {d}: POV rate {ro.metrics[d]['pov_rate_bps']} vs {want}")
    # a day the C++ skipped must be one without history (VWAP/POV day 1), never a silent gap
    for d in order:
        if d not in ro.metrics:
            rec.check(algo in ("vwap", "pov") and d == order[0], f"{where} {d}: no result for this day")


# ---------------------------------------------------------------- statistics

def sign_flip_p(d, rng, mc=200_000):
    """Two-sided paired sign-flip permutation test of mean(d) == 0 (exact for n <= 16)."""
    d = np.asarray(d, float)
    n = len(d)
    if n == 0:
        return float("nan")
    t = abs(d.mean())
    if n <= 16:
        signs = np.array(list(itertools.product((1, -1), repeat=n)), float)
    else:
        signs = rng.choice((1.0, -1.0), size=(mc, n))
    stats = np.abs(signs @ d / n)
    hits = np.count_nonzero(stats >= t - 1e-12)
    return hits / len(signs) if n <= 16 else (hits + 1) / (mc + 1)


def bootstrap_ci(x, rng, b=10_000, level=0.95):
    x = np.asarray(x, float)
    if len(x) < 2:
        return float("nan"), float("nan")
    means = x[rng.integers(0, len(x), size=(b, len(x)))].mean(axis=1)
    a = (1 - level) / 2
    return float(np.quantile(means, a)), float(np.quantile(means, 1 - a))


def holm(ps):
    order = sorted(range(len(ps)), key=lambda i: ps[i])
    adj, running = [0.0] * len(ps), 0.0
    for k, i in enumerate(order):
        running = max(running, min(1.0, (len(ps) - k) * ps[i]))
        adj[i] = running
    return adj


# ---------------------------------------------------------------- analysis

METRICS = [("is_total", "shortfall incl. unfilled bp"), ("vs_vwap", "vs VWAP bp")]


def analyze(cfg, out):
    exps = {e.name: e for e in experiments(cfg, out)}
    rec = Recon()
    results = {}        # exp -> algo -> date -> row
    days_by_exp = {}
    for name, e in exps.items():
        bars = load_bars(ROOT / e.data)
        days = {d: Day(b, e.models, e.start, e.end) for d, b in bars.items()}
        days_by_exp[name] = days
        results[name] = {}
        for algo in cfg["algos"]:
            ro = RunOut(out / "runs" / name / algo, algo)
            rows = {}
            pov_rate = None
            for d in ro.metrics:
                pov_rate = int(ro.metrics[d]["pov_rate_bps"]) if algo == "pov" else None
                rows[d] = tca_day(algo, days[d], ro.fills[d], ro.orders[d], ro.schedule.get(d), e, cfg, pov_rate)
                m = ro.metrics[d]
                rows[d].update(risk_rejects=int(m["risk_rejects"]), exchange_cancels=int(m["exchange_cancels"]),
                               anomalies=int(m["anomalies"]), unsettled=int(m["unsettled"]),
                               replaces=int(m["replace_requests"]), cancels=int(m["cancel_requests"]),
                               pov_rate=pov_rate)
            reconcile_run(rec, e, algo, ro, days, rows)
            results[name][algo] = rows
            for d, r in rows.items():
                rec.check(r["anomalies"] == 0 and r["unsettled"] == 0, f"{name}/{algo} {d}: OMS anomalies or unsettled orders")
    # determinism and walk-forward truncation
    for algo in cfg["algos"]:
        a, b = out / "runs" / "historical" / algo, out / "runs" / "check_repeat" / algo
        for f in (f"fills_{algo}.csv", "algo_metrics.csv", f"orders_{algo}.csv"):
            rec.check((a / f).read_bytes() == (b / f).read_bytes(), f"repeat run differs: {algo} {f}")
        full, cut = results["historical"][algo], results["check_truncated"][algo]
        for d, r in cut.items():
            same = all(r[k] == full[d][k] for k in ("filled", "avg", "orders", "fills")) and \
                (r["target"] == full[d]["target"])
            rec.check(same, f"walk-forward: {algo} {d} changed when a LATER day was removed")
    stats = statistics_table(cfg, results, exps)
    write_outputs(cfg, out, exps, results, days_by_exp, stats, rec)
    charts(cfg, out, exps, results, days_by_exp, stats)
    print(f"reconciliation: {rec.checks} checks, {len(rec.problems)} problems")
    for p in rec.problems[:40]:
        print("  " + p)
    return 0 if not rec.problems else 1


def common_days(res):
    ds = None
    for rows in res.values():
        s = set(rows)
        ds = s if ds is None else ds & s
    return sorted(ds or [])


def statistics_table(cfg, results, exps):
    """Per experiment: per-algo means with bootstrap CIs, and paired differences vs TWAP with
    sign-flip permutation p-values, Holm-adjusted within the experiment."""
    rng = np.random.default_rng(cfg["seed"])
    stats = {}
    for name, res in results.items():
        if exps[name].kind == "check":
            continue
        days = common_days(res)
        per_algo, paired = {}, []
        for algo in cfg["algos"]:
            rows = [res[algo][d] for d in days]
            entry = {"n": len(rows)}
            for key, _ in METRICS + [("completion", ""), ("participation", ""), ("sched_rmse", ""),
                                     ("spread_cost", ""), ("depth_impact_cost", ""), ("fees", ""),
                                     ("is_with_fees", ""), ("fills", ""), ("orders", ""), ("fill_ratio", ""),
                                     ("maker_pct", ""), ("vs_arrival", ""), ("tracking_gap", "")]:
                xs = np.array([r[key] for r in rows], float)
                ok = xs[~np.isnan(xs)]
                entry[key] = float(ok.mean()) if len(ok) else float("nan")
                entry[key + "_sd"] = float(ok.std(ddof=1)) if len(ok) > 1 else float("nan")
                if key in dict(METRICS):
                    entry[key + "_ci"] = bootstrap_ci(ok, rng)
            entry["rejected"] = sum(r["rejected"] + r["risk_rejects"] for r in rows)
            entry["risk_rejects"] = sum(r["risk_rejects"] for r in rows)
            per_algo[algo] = entry
        for key, label in METRICS:
            for algo in cfg["algos"][1:]:
                d = [res[algo][x][key] - res["twap"][x][key] for x in days
                     if not math.isnan(res[algo][x][key]) and not math.isnan(res["twap"][x][key])]
                paired.append(dict(metric=key, label=label, algo=algo, n=len(d),
                                   mean=float(np.mean(d)) if d else float("nan"), ci=bootstrap_ci(d, rng),
                                   p=sign_flip_p(d, rng), min_p=2.0 / 2 ** len(d) if len(d) <= 16 else float("nan")))
        adj = holm([x["p"] for x in paired])
        for x, a in zip(paired, adj):
            x["p_holm"] = a
        stats[name] = dict(days=days, per_algo=per_algo, paired=paired)
    return stats


def fmt(x, spec="+.1f"):
    return "n/a" if x is None or (isinstance(x, float) and math.isnan(x)) else format(x, spec)


def write_outputs(cfg, out, exps, results, days_by_exp, stats, rec):
    # per algo-day table
    keys = ["filled", "completion", "avg", "vwap", "arrival", "vs_vwap", "vs_arrival", "is_exec", "is_opp",
            "is_total", "fees", "is_with_fees", "spread_cost", "depth_impact_cost", "maker_pct",
            "participation", "tracking_gap", "sched_rmse", "sched_max_behind", "orders", "fills",
            "filled_orders", "cancelled", "rejected", "risk_rejects", "exchange_cancels", "replaces",
            "cancels", "fill_ratio", "pov_rate"]
    with open(out / "tca_days.csv", "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["experiment", "data", "algo", "date"] + keys)
        for name, res in results.items():
            data = "observed" if exps[name].observed else "SYNTHETIC"
            for algo, rows in res.items():
                for d, r in sorted(rows.items()):
                    w.writerow([name, data, algo, d] + [("" if r.get(k) is None else
                                                         (f"{r[k]:.4f}" if isinstance(r[k], float) else r[k])) for k in keys])
    with open(out / "paired_tests.csv", "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["experiment", "metric", "algo_minus_twap", "n_days", "mean_bp", "ci95_lo", "ci95_hi",
                    "p_sign_flip", "p_holm", "smallest_possible_p"])
        for name, s in stats.items():
            for x in s["paired"]:
                w.writerow([name, x["metric"], x["algo"], x["n"], f"{x['mean']:.3f}", f"{x['ci'][0]:.3f}",
                            f"{x['ci'][1]:.3f}", f"{x['p']:.4f}", f"{x['p_holm']:.4f}", fmt(x["min_p"], ".4f")])
    L = ["# Phase 8 transaction cost analysis (generated by tools/tca.py)", "",
         "Regenerate: `python tools/tca.py all` (config: `tools/tca_config.json`). Buy-side signs: "
         "+ = cost (paid more than the benchmark), - = saving.", "",
         "**Observed vs modelled.** Only the one-minute bars of `data/RELIANCE_1m.csv` (price, volume) are "
         "observations. Quotes, depth, partial fills, latency, impact, queue position and fees are model "
         "assumptions listed per experiment below; every scenario except `historical` is synthetic, made by "
         "transforming the observed bars. Results describe this simulator under these assumptions, not "
         "what the strategies would achieve on a real exchange.", "",
         f"**Reconciliation:** {rec.checks} independent checks of the Python recomputation against the C++ "
         f"logs (fills, orders, metrics, walk-forward schedules and POV rates, a repeat run, a truncated-"
         f"history run): **{len(rec.problems)} problems**.", ""]
    L += ["## Experiments", "", "| experiment | data | what changed | models |", "|---|---|---|---|"]
    for name, e in exps.items():
        if e.kind == "check":
            continue
        data = "observed bars" if e.observed else "**synthetic**"
        what = e.about or ", ".join(f"{k}" for k in cfg.get("sensitivity", {}).get(name, {}).get("models", {})) \
            or ("parent " + str(e.parent["qty"]) if e.parent["qty"] != cfg["parent"]["qty"] else "")
        L.append(f"| {name} | {data} | {what} | {e.model_text()} |")
    L += ["", f"Fees (assumption, illustrative): {fees_text(cfg['fees'])}.", ""]
    L += ["## Scenario market moves (measured on the generated bars)", "",
          "| experiment | days | mean day return (09:30-15:00) | mean |1-min return| bp | mean window volume |",
          "|---|---:|---:|---:|---:|"]
    for name, e in exps.items():
        if e.kind != "scenario":
            continue
        ds = days_by_exp[name]
        rets = [(x.last - x.arrival) / x.arrival * 100 for x in ds.values() if x.win]
        absr = [abs(b[2] - a[2]) / a[2] * 1e4 for x in ds.values() for a, b in zip(x.win, x.win[1:])]
        L.append(f"| {name} | {len(ds)} | {np.mean(rets):+.2f}% | {np.mean(absr):.2f} | "
                 f"{np.mean([x.vol for x in ds.values()]):,.0f} |")
    L += ["", "## Results by experiment", "",
          "Means over the days every algo traded (VWAP and POV need one earlier day, so the first day is "
          "dropped for all). [95% bootstrap CI of the mean].", ""]
    for name, s in stats.items():
        e = exps[name]
        L += [f"### {name} ({'observed bars' if e.observed else 'SYNTHETIC'}; {len(s['days'])} days)", "",
              "| algo | completion | shortfall incl. unfilled bp [CI] | vs VWAP bp [CI] | spread bp | depth+impact bp | "
              "fees bp | shortfall + fees bp | participation | sched RMSE pp | fills | orders | fill ratio | at/below bid | rejects |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for algo, a in s["per_algo"].items():
            L.append(f"| {algo} | {a['completion']:.1f}% | {fmt(a['is_total'])} [{fmt(a['is_total_ci'][0])}, "
                     f"{fmt(a['is_total_ci'][1])}] | {fmt(a['vs_vwap'])} [{fmt(a['vs_vwap_ci'][0])}, "
                     f"{fmt(a['vs_vwap_ci'][1])}] | {fmt(a['spread_cost'])} | {fmt(a['depth_impact_cost'])} | "
                     f"{fmt(a['fees'], '.1f')} | {fmt(a['is_with_fees'])} | {a['participation']:.4f}% | "
                     f"{fmt(a['sched_rmse'], '.2f')} | {a['fills']:.0f} | {a['orders']:.0f} | "
                     f"{a['fill_ratio']:.0f}% | {a['maker_pct']:.0f}% | {a['rejected']} |")
        L += ["", "Paired vs TWAP (same days; difference = algo - TWAP; sign-flip permutation test, "
                  "Holm-adjusted over the 8 comparisons of this experiment):", "",
              "| metric | algo - TWAP | mean bp | 95% CI | p | p (Holm) |", "|---|---|---:|---:|---:|---:|"]
        for x in s["paired"]:
            L.append(f"| {x['label']} | {x['algo']} | {fmt(x['mean'])} | [{fmt(x['ci'][0])}, {fmt(x['ci'][1])}] | "
                     f"{x['p']:.3f} | {x['p_holm']:.3f} |")
        L.append("")
    L += ["## Column definitions", "",
          "- **shortfall incl. unfilled**: implementation shortfall vs the arrival mid (first tick at or after the "
          "window start) over the whole parent; unfilled shares are charged at the window's last mid "
          "(opportunity cost). Executed part + opportunity part, bp of parent x arrival.",
          "- **vs VWAP**: average fill price vs the market VWAP of the window's bars (closes weighted by volume: "
          "a bar-based approximation; no trade-level data). Filled shares only.",
          "- **spread / depth+impact**: each fill against the modelled quote mid at its tick. Up to the half "
          "spread is spread cost; beyond it is walking the synthetic depth plus simulated impact. A buy below "
          "the mid is a passive fill and counts as negative spread cost. bp of filled notional at mid.",
          "- **fees**: the illustrative schedule above on filled notional, bp of parent x arrival.",
          "- **participation**: own filled / (window market volume + own filled).",
          "- **sched RMSE**: RMS over the 5-minute buckets of (own cumulative fills - own target at that bucket), "
          "pp of the parent. Target = the C++ schedule (TWAP, VWAP, passive) or the nominal POV target "
          "rate/(1-rate) x cumulative market volume; iceberg has no schedule (n/a).",
          "- **fill ratio**: filled / child quantity sent. **at/below bid**: share of filled quantity priced at or "
          "better than the bid when its order was created (passive fills; with order latency also aggressive orders "
          "the market moved towards before they arrived).",
          "- **rejects**: orders rejected by risk or the exchange, summed over the days.",
          "- **spread / depth+impact** use the same decision-time mid: crossing costs +half spread, a passive fill "
          "earns it (-half); the rest (depth walked, simulated impact, and the move between decision and fill) is "
          "depth+impact.", ""]
    (out / "tca_summary.md").write_text("\n".join(L), newline="\n")
    lines = [f"{rec.checks} checks, {len(rec.problems)} problems"] + rec.problems
    (out / "reconciliation.txt").write_text("\n".join(lines) + "\n", newline="\n")


def fees_text(f):
    return (f"brokerage {f['brokerage_bps']} bp, exchange {f['exchange_txn_bps']} bp, SEBI {f['sebi_bps']} bp, "
            f"STT {f['stt_buy_bps']} bp (buy) / {f['stt_sell_bps']} bp (sell), stamp {f['stamp_buy_bps']} bp (buy), "
            f"GST {f['gst_pct_on_brokerage_and_charges']}% on brokerage + exchange + SEBI = "
            f"{fees_paise(10_000, 'buy', f):.2f} bp per buy")


# ---------------------------------------------------------------- charts

def style():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2,
                         "ytick.color": INK2, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
                         "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 9.5,
                         "axes.titleweight": "bold", "figure.dpi": 130, "savefig.bbox": "tight",
                         "legend.frameon": False})
    return plt


def hours(secs):
    return [s / 3600 for s in secs]


def charts(cfg, out, exps, results, days_by_exp, stats):
    plt = style()
    pdir = out / "plots"
    pdir.mkdir(exist_ok=True)
    e = exps["historical"]
    days = days_by_exp["historical"]
    day = stats["historical"]["days"][-1]
    st, sl = e.start, e.parent["slice_min"] * 60
    n = len(results["historical"]["twap"][day]["cum_ours"])
    ends = [st + (i + 1) * sl for i in range(n)]
    P = e.parent["qty"]

    # 1. cumulative target vs execution, one panel per algo, one day
    fig, axs = plt.subplots(1, 5, figsize=(13, 3.0), sharey=True)
    mkt = results["historical"]["twap"][day]["mkt_buckets"]
    cm = np.cumsum(mkt) / sum(mkt) * 100
    for ax, algo in zip(axs, cfg["algos"]):
        r = results["historical"][algo][day]
        ax.plot(hours(ends), cm, color=INK2, lw=1, ls=":", label="market volume")
        if r["target"]:
            ax.step(hours(ends), np.array(r["target"]) / P * 100, where="post", color=INK, lw=1.2, ls="--",
                    label="own target")
        ax.step(hours(ends), np.array(r["cum_ours"]) / P * 100, where="post", color=COLORS[algo], lw=2,
                label="executed")
        ax.set_title(f"{algo}  ({r['completion']:.0f}% done)")
        ax.set_xlabel("IST hour")
        ax.set_xlim(st / 3600, e.end / 3600)
    axs[0].set_ylabel("cumulative % of parent")
    axs[0].legend(loc="upper left", fontsize=8)
    fig.suptitle(f"Cumulative target vs execution, {day} (observed bars, modelled fills)", x=0.01, ha="left",
                 fontweight="bold", y=1.0)
    fig.subplots_adjust(top=0.82, wspace=0.12)
    fig.savefig(pdir / "cumulative_target_vs_execution.png")
    plt.close(fig)

    # 2. volume curves: each real day's bucket share, the walk-forward profile used on `day`, and `day`
    fig, ax = plt.subplots(figsize=(8, 3.6))
    order = sorted(days)
    for d in order:
        v = bucket_volumes(days[d], st, e.end, sl)
        ax.plot(hours(ends), np.array(v) / sum(v) * 100, color="#c8c8c8" if d != day else COLORS["vwap"],
                lw=0.9 if d != day else 2, zorder=1 if d != day else 3,
                label=f"{day} realised" if d == day else ("other recorded days" if d == order[0] else None))
    sch = walk_forward_schedule("vwap", [days[x] for x in order[:order.index(day)]], e)
    w = np.diff([0] + [c for _, c in sch]) / P * 100
    ax.step(hours(ends), w, where="pre", color=COLORS["twap"], lw=2, zorder=4,
            label=f"VWAP profile used on {day} (earlier days only)")
    ax.axhline(100 / n, color=INK, lw=1, ls="--", label="flat (TWAP)")
    ax.legend(loc="upper right", fontsize=8)
    ax.set_ylabel("% of window volume per 5-min bucket")
    ax.set_xlabel("IST hour")
    ax.set_title("Intraday volume curves: walk-forward VWAP profile vs the day it was used on", loc="left")
    fig.savefig(pdir / "volume_curves.png")
    plt.close(fig)

    # 3. execution prices on `day`: price path and each algo's fills (small multiples)
    fig, axs = plt.subplots(5, 1, figsize=(9, 8.5), sharex=True, sharey=True)
    tk = days[day].win
    for ax, algo in zip(axs, cfg["algos"]):
        ax.plot(hours([t[1] for t in tk]), [t[2] / 100 for t in tk], color=INK2, lw=0.9)
        ro = RunOut(out / "runs" / "historical" / algo, algo)
        fs = ro.fills[day]
        if fs:
            ax.scatter(hours([sec_of_day(f[0]) for f in fs]), [f[3] / 100 for f in fs],
                       s=[max(10, min(60, f[2] / 5)) for f in fs], color=COLORS[algo], edgecolor="white",
                       linewidth=0.6, zorder=3)
        r = results["historical"][algo][day]
        ax.axhline(days[day].vwap / 100, color=INK, lw=0.8, ls="--")
        ax.text(1.0, 1.0, f"{algo}: avg {fmt(r['avg'] / 100 if r['avg'] else None, '.2f')}, "
                          f"vs VWAP {fmt(r['vs_vwap'])} bp", transform=ax.transAxes, ha="right", va="top",
                fontsize=8.5, color=INK)
    fig.text(0.01, 0.955, "grey line: bar close (the modelled mid); dashed: market VWAP of the window; "
                          "dots: fills, size ~ quantity", fontsize=8.5, color=INK2)
    axs[-1].set_xlabel("IST hour")
    axs[2].set_ylabel("price (Rs)")
    fig.suptitle(f"Execution prices, {day} (observed bars, modelled fills)", x=0.01, ha="left",
                 fontweight="bold", y=0.985)
    fig.subplots_adjust(top=0.93, hspace=0.15)
    fig.savefig(pdir / "execution_prices.png")
    plt.close(fig)

    # 4. transaction costs: mean shortfall (incl. unfilled) with bootstrap CI, per scenario
    scen = [n_ for n_, x in exps.items() if x.kind == "scenario"]
    fig, axs = plt.subplots(2, 4, figsize=(13, 5.6), sharey=True)
    for ax, name in zip(axs.flat, scen):
        pa = stats[name]["per_algo"]
        ys = range(len(cfg["algos"]))[::-1]
        for y, algo in zip(ys, cfg["algos"]):
            a = pa[algo]
            lo, hi = a["is_total_ci"]
            ax.plot([lo, hi], [y, y], color=COLORS[algo], lw=2, solid_capstyle="round")
            ax.scatter([a["is_total"]], [y], s=40, color=COLORS[algo], edgecolor="white", linewidth=1, zorder=3)
        ax.axvline(0, color=INK2, lw=0.8)
        ax.set_yticks(list(ys))
        ax.set_yticklabels(cfg["algos"])
        ax.set_title(f"{name} ({'observed' if exps[name].observed else 'synthetic'}, n={len(stats[name]['days'])})")
        ax.set_xlabel("shortfall incl. unfilled, bp")
    fig.suptitle("Transaction cost by scenario: mean implementation shortfall with 95% bootstrap CI "
                 "(+ = cost; modelled fills)", x=0.01, ha="left", fontweight="bold")
    fig.tight_layout()
    fig.savefig(pdir / "transaction_costs.png")
    plt.close(fig)

    # 5. paired differences vs TWAP, historical and bootstrap
    fig, axs = plt.subplots(1, 2, figsize=(11, 3.2), sharey=True)
    for ax, name in zip(axs, ["historical", "bootstrap_30d"]):
        px = [x for x in stats[name]["paired"] if x["metric"] == "is_total"]
        ys = range(len(px))[::-1]
        for y, x in zip(ys, px):
            ax.plot(x["ci"], [y, y], color=COLORS[x["algo"]], lw=2, solid_capstyle="round")
            ax.scatter([x["mean"]], [y], s=40, color=COLORS[x["algo"]], edgecolor="white", linewidth=1, zorder=3)
            ph = "<0.001" if x["p_holm"] < 0.001 else f"{x['p_holm']:.2f}"
            ax.text(x["ci"][1], y, f"  p(Holm) {ph}", va="center", fontsize=8, color=INK)
        ax.axvline(0, color=INK2, lw=0.8)
        ax.set_yticks(list(ys))
        ax.set_yticklabels([f"{x['algo']} - twap" for x in px])
        ax.set_title(f"{name} (n={len(stats[name]['days'])} paired days"
                     + (", observed bars)" if exps[name].observed else ", SYNTHETIC: resampled from 7 real days)"))
        ax.set_xlabel("difference in shortfall incl. unfilled, bp")
    fig.suptitle("Paired difference vs TWAP, 95% bootstrap CI (left of 0 = cheaper than TWAP)", x=0.01,
                 ha="left", fontweight="bold")
    fig.tight_layout()
    fig.savefig(pdir / "paired_vs_twap.png")
    plt.close(fig)

    # 6. latency distributions (measured, one serial run per algo)
    samples = defaultdict(list)
    for algo in cfg["algos"]:
        for r in read_csv(out / "latency" / algo / "latency_samples.csv"):
            samples[r["stage"]].append(int(r["ns"]))
    if samples:
        stages = sorted(samples, key=lambda s: np.median(samples[s]))
        fig, ax = plt.subplots(figsize=(9, 4))
        blues = ["#b6d5f8", "#84b9f3", "#338ced", "#1b64be", "#1757ac", "#0e3f73"]
        for k, s in enumerate(stages[:6]):
            x = np.sort(np.array(samples[s]))
            y = np.arange(1, len(x) + 1) / len(x)
            p50, p99 = np.percentile(x, 50), np.percentile(x, 99)
            ax.step(x, y, where="post", color=blues[k], lw=1.8,
                    label=f"{s}: p50 {p50:,.0f}  p99 {p99:,.0f}  (n={len(x):,})")
        ax.legend(loc="lower right", fontsize=8, title="stage (ns)", title_fontsize=8)
        ax.set_xscale("log")
        ax.set_xlabel("ns (log scale)")
        ax.set_ylabel("fraction of samples")
        ax.set_title("Measured latency per pipeline stage (ECDF): historical bars, all 5 algos\n"
                     "WSL2 laptop, Release build: compare shapes, not absolutes", loc="left")
        fig.savefig(pdir / "latency_distributions.png")
        plt.close(fig)


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("step", choices=["all", "prepare", "run", "analyze"])
    ap.add_argument("--config", default=str(ROOT / "tools/tca_config.json"))
    ap.add_argument("--out", default=str(ROOT / "results/phase8"))
    a = ap.parse_args()
    cfg = json.loads(Path(a.config).read_text())
    out = Path(a.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    if a.step in ("all", "prepare"):
        prepare(cfg, out)
    if a.step in ("all", "run"):
        run(cfg, out)
    if a.step in ("all", "analyze"):
        sys.exit(analyze(cfg, out))


if __name__ == "__main__":
    main()
