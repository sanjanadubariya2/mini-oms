"""Post-trade analysis of a mini_oms run.

Reads the bars (data/) and what the C++ run wrote (results/), then:
  1. recomputes every benchmark independently and checks it against the C++ numbers,
  2. measures cost vs market VWAP and vs arrival, per day and per algo,
  3. measures how closely each algo followed the market's volume curve,
  4. draws the charts into results/plots/ and writes results/analysis.md.

Run from the project root after `./build/mini_oms` (default TWAP/VWAP run):
    python tools/analyze.py
Exit code 1 if the recomputed numbers disagree with the C++ ones.
"""
from __future__ import annotations

import argparse
import math
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

IST = "Asia/Kolkata"
ALGOS = ["twap", "vwap"]

# Colours: reference categorical palette, light mode, fixed order (slot 1, slot 2).
COLOR = {"twap": "#257de0", "vwap": "#f47230"}
MARKET = "#8c8c8c"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e6e6e6"


# --------------------------------------------------------------------------- loading
def load_bars(path: Path) -> pd.DataFrame:
    bars = pd.read_csv(path)
    bars["t"] = pd.to_datetime(bars["ts_ns"], unit="ns", utc=True).dt.tz_convert(IST)
    bars["date"] = bars["t"].dt.strftime("%Y-%m-%d")
    bars["sec"] = bars["t"].dt.hour * 3600 + bars["t"].dt.minute * 60 + bars["t"].dt.second
    # Prices to integer paise exactly as the C++ loader does (no float rounding drift).
    bars["close_p"] = (bars["close"] * 100).round().astype("int64")
    return bars


def load_fills(results: Path) -> dict[str, pd.DataFrame]:
    out = {}
    for algo in ALGOS:
        f = pd.read_csv(results / f"fills_{algo}.csv", dtype={"date": str})
        f["t"] = pd.to_datetime(f["ts_ns"], unit="ns", utc=True).dt.tz_convert(IST)
        f["px_p"] = (f["px"] * 100).round().astype("int64")
        out[algo] = f
    return out


def parse_hhmm(s: str) -> int:
    h, m = s.split(":")
    return int(h) * 3600 + int(m) * 60


# --------------------------------------------------------------------------- maths
def round_div(num: int, den: int) -> int:
    """(num + den/2) / den with C++ integer semantics, for positive values."""
    return (num + den // 2) // den


def window(bars_day: pd.DataFrame, start: int, end: int) -> pd.DataFrame:
    return bars_day[(bars_day["sec"] >= start) & (bars_day["sec"] < end)]


def market_vwap_paise(win: pd.DataFrame) -> int:
    vol = int(win["volume"].sum())
    notional = int((win["close_p"] * win["volume"]).sum())
    return round_div(notional, vol)


def cost_bps(side: str, px: float, bench: float) -> float:
    diff = (px - bench) / bench * 1e4
    return diff if side == "BUY" else -diff


def tracking_error_pp(win: pd.DataFrame, fills: pd.DataFrame) -> tuple[float, pd.DataFrame]:
    """Mean |cumulative executed share - cumulative market volume share|, in percentage points,
    sampled at every bar of the window. A perfect VWAP tracker scores 0."""
    mkt = win["volume"].cumsum() / win["volume"].sum()
    by_bar = fills.groupby("ts_ns")["qty"].sum()
    done = win["ts_ns"].map(by_bar).fillna(0).cumsum() / fills["qty"].sum()
    curve = pd.DataFrame({"t": win["t"].to_numpy(), "market": mkt.to_numpy(), "algo": done.to_numpy()})
    return float((curve["algo"] - curve["market"]).abs().mean() * 100), curve


# --------------------------------------------------------------------------- analysis
def analyse(bars, fills, days_csv, start, end, half_spread_p):
    rows, curves, problems = [], {}, []
    for _, d in days_csv.iterrows():
        algo, date, side = d["algo"], d["date"], d["side"]
        win = window(bars[bars["date"] == date], start, end)
        f = fills[algo][fills[algo]["date"] == date]
        if int(d["filled_qty"]) == 0 and f.empty:
            # possible with the limit order book: the day's orders found no liquidity
            print(f"note: {algo} {date}: no fills (book ran dry); left out of the analysis")
            continue
        if win.empty or f.empty:
            problems.append(f"{algo} {date}: no bars or no fills to analyse")
            continue

        # 1. recompute and compare with the C++ numbers (to the paisa)
        vwap_p = market_vwap_paise(win)
        first = win.iloc[0]
        arrival_p = first["close_p"]  # mid of a synthetic spread centred on close
        qty = int(f["qty"].sum())
        avg_p = round_div(int((f["px_p"] * f["qty"]).sum()), qty)
        for name, mine, theirs in [
            ("market VWAP", vwap_p, round(d["mkt_vwap"] * 100)),
            ("arrival mid", arrival_p, round(d["arrival_mid"] * 100)),
            ("avg fill px", avg_p, round(d["avg_px"] * 100)),
            ("filled qty", qty, int(d["filled_qty"])),
        ]:
            if mine != theirs:
                problems.append(f"{algo} {date}: {name} python={mine} c++={theirs}")
        # one fill per order with the touch model; with the book an order can fill in pieces
        if f["order_id"].nunique() > int(d["orders"]):
            problems.append(f"{algo} {date}: fills from {f['order_id'].nunique()} orders, c++ sent {int(d['orders'])}")

        # 2. costs. The spread part is what crossing the synthetic spread costs at the
        # benchmark price; the rest is timing (when in the day the algo bought).
        vs_vwap = cost_bps(side, avg_p, vwap_p)
        spread = half_spread_p / vwap_p * 1e4
        te, curve = tracking_error_pp(win, f)
        curves[(algo, date)] = curve
        rows.append({
            "algo": algo, "date": date, "side": side, "qty": qty, "orders": int(d["orders"]),
            "avg_px": avg_p / 100, "mkt_vwap": vwap_p / 100, "arrival": arrival_p / 100,
            "vs_vwap_bps": vs_vwap, "spread_bps": spread, "timing_bps": vs_vwap - spread,
            "vs_arrival_bps": cost_bps(side, avg_p, arrival_p),
            "tracking_pp": te, "late_fills": int(d["late_fill_orders"]),
        })
    return pd.DataFrame(rows), curves, problems


def summarise(res: pd.DataFrame) -> pd.DataFrame:
    common = sorted(set(res[res.algo == "twap"].date) & set(res[res.algo == "vwap"].date))
    c = res[res.date.isin(common)]
    out = []
    for algo in ALGOS:
        a = c[c.algo == algo]
        n = len(a)
        out.append({
            "algo": algo.upper(), "days": n,
            "vs_vwap_mean": a.vs_vwap_bps.mean(), "vs_vwap_sd": a.vs_vwap_bps.std(ddof=1),
            "vs_arrival_mean": a.vs_arrival_bps.mean(),
            "spread_mean": a.spread_bps.mean(), "timing_mean": a.timing_bps.mean(),
            "tracking_mean": a.tracking_pp.mean(),
        })
    s = pd.DataFrame(out)
    # Paired difference VWAP - TWAP, day by day, with a naive t statistic.
    t = c[c.algo == "twap"].set_index("date")
    v = c[c.algo == "vwap"].set_index("date")
    diff = (v.vs_vwap_bps - t.vs_vwap_bps).dropna()
    te_diff = (v.tracking_pp - t.tracking_pp).dropna()
    paired = {
        "days": common,
        "cost_diff_mean": diff.mean(),
        "cost_diff_t": diff.mean() / (diff.std(ddof=1) / math.sqrt(len(diff))) if len(diff) > 1 else float("nan"),
        "tracking_wins": int((te_diff < 0).sum()),
        "tracking_diff_mean": te_diff.mean(),
    }
    return s, paired


# --------------------------------------------------------------------------- charts
def style(ax):
    ax.set_facecolor("white")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=TEXT_2, labelsize=8, length=0)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def hour_axis(ax):
    ax.xaxis.set_major_locator(matplotlib.dates.HourLocator(interval=2, tz=IST))
    ax.xaxis.set_major_formatter(matplotlib.dates.DateFormatter("%H:%M", tz=IST))


def grid_axes(n, title):
    cols = 2
    rows = math.ceil(n / cols)
    fig, axes = plt.subplots(rows, cols, figsize=(11, 2.6 * rows), squeeze=False)
    fig.suptitle(title, x=0.01, ha="left", fontsize=12, color=TEXT, fontweight="bold")
    for ax in axes.flat[n:]:
        ax.set_visible(False)
    return fig, list(axes.flat[:n])


def plot_fills(bars, fills, dates, start, end, path):
    fig, axes = grid_axes(len(dates), "Child fills over the price, one panel per day (09:30-15:00 window shaded)")
    for ax, date in zip(axes, dates):
        style(ax)
        day = bars[bars.date == date]
        ax.plot(day.t, day.close, color=MARKET, linewidth=1.2, label="Last price")
        w = window(day, start, end)
        ax.axvspan(w.t.iloc[0], w.t.iloc[-1], color="#f4f4f4", zorder=0)
        # Both algos trade on the same ticks, so the same prices: TWAP as a ring, VWAP as a dot
        # inside it, so neither hides the other.
        f = fills["twap"][fills["twap"].date == date]
        if not f.empty:
            ax.scatter(f.t, f.px, s=46, facecolors="none", edgecolors=COLOR["twap"], linewidths=1.3,
                       zorder=3, label="TWAP fill")
        f = fills["vwap"][fills["vwap"].date == date]
        if not f.empty:
            ax.scatter(f.t, f.px, s=13, color=COLOR["vwap"], linewidths=0, zorder=4, label="VWAP fill")
        ax.set_title(date + ("   (VWAP has no volume history yet)" if fills["vwap"][fills["vwap"].date == date].empty
                             else ""), loc="left", fontsize=9, color=TEXT_2)
        hour_axis(ax)
    handles, labels = axes[0].get_legend_handles_labels()
    for ax in axes[1:]:  # the first day may lack VWAP fills: collect every label once
        for h, lab in zip(*ax.get_legend_handles_labels()):
            if lab not in labels:
                handles.append(h)
                labels.append(lab)
    fig.legend(handles, labels, loc="upper right", ncol=3, frameon=False, fontsize=9, bbox_to_anchor=(0.99, 1.0))
    fig.supylabel("Price (Rs)", fontsize=9, color=TEXT_2)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)


def plot_costs(res, path):
    common = sorted(set(res[res.algo == "twap"].date) & set(res[res.algo == "vwap"].date))
    x = np.arange(len(common))
    width = 0.38
    fig, ax = plt.subplots(figsize=(9, 3.8))
    style(ax)
    for i, algo in enumerate(ALGOS):
        a = res[res.algo == algo].set_index("date").loc[common]
        bars_ = ax.bar(x + (i - 0.5) * width, a.vs_vwap_bps, width=width - 0.04, color=COLOR[algo], label=algo.upper())
        for b, v in zip(bars_, a.vs_vwap_bps):
            ax.annotate(f"{v:+.1f}", (b.get_x() + b.get_width() / 2, v), xytext=(0, 3 if v >= 0 else -3),
                        textcoords="offset points", ha="center", va="bottom" if v >= 0 else "top",
                        fontsize=7, color=TEXT_2)
    ax.axhline(0, color=TEXT_2, linewidth=0.8)
    ax.set_xticks(x, common)
    ax.set_ylabel("Cost vs market VWAP (bps)\nabove 0 = paid more", fontsize=9, color=TEXT_2)
    ax.set_title("Cost vs market VWAP per day, buy 5000 shares 09:30-15:00", loc="left", fontsize=11, color=TEXT,
                 fontweight="bold")
    ax.legend(frameon=False, fontsize=9, loc="upper right")
    fig.tight_layout()
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)


def plot_tracking(curves, res, path):
    dates = sorted({d for (a, d) in curves if a == "vwap"})
    fig, axes = grid_axes(len(dates), "Share of the order done vs share of the day's volume traded")
    for ax, date in zip(axes, dates):
        style(ax)
        m = curves[("vwap", date)]
        ax.plot(m.t, m.market * 100, color=MARKET, linewidth=2.5, label="Market volume")
        for algo in ALGOS:
            c = curves.get((algo, date))
            if c is not None:
                te = res[(res.algo == algo) & (res.date == date)].tracking_pp.iloc[0]
                ax.plot(c.t, c.algo * 100, color=COLOR[algo], linewidth=1.6,
                        label=f"{algo.upper()} (off by {te:.1f} pp)")
        ax.set_ylim(0, 100)
        ax.set_title(date, loc="left", fontsize=9, color=TEXT_2)
        ax.legend(frameon=False, fontsize=7.5, loc="upper left")
        hour_axis(ax)
    fig.supylabel("Cumulative %", fontsize=9, color=TEXT_2)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)


# --------------------------------------------------------------------------- report
def md_table(df: pd.DataFrame, fmt: dict[str, str]) -> str:
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---:" if c in fmt else "---" for c in cols) + "|"]
    for _, r in df.iterrows():
        lines.append("| " + " | ".join(format(r[c], fmt[c]) if c in fmt else str(r[c]) for c in cols) + " |")
    return "\n".join(lines)


def write_report(res, summary, paired, problems, latency, path, start_s, end_s):
    days = res[["date", "algo", "avg_px", "mkt_vwap", "vs_vwap_bps", "spread_bps", "timing_bps",
                "vs_arrival_bps", "tracking_pp", "late_fills"]].copy()
    days["algo"] = days["algo"].str.upper()
    days = days.sort_values(["date", "algo"])
    days.columns = ["date", "algo", "avg fill", "mkt VWAP", "vs VWAP bps", "spread bps", "timing bps",
                    "vs arrival bps", "tracking pp", "late fills"]
    f2 = "{:.2f}".format
    day_fmt = {c: ".2f" for c in ["avg fill", "mkt VWAP"]} | {c: "+.1f" for c in
                                                             ["vs VWAP bps", "spread bps", "timing bps",
                                                              "vs arrival bps"]} | {"tracking pp": ".1f",
                                                                                    "late fills": "d"}
    s = summary.rename(columns={"vs_vwap_mean": "vs VWAP mean bps", "vs_vwap_sd": "sd bps",
                                "vs_arrival_mean": "vs arrival mean bps", "spread_mean": "spread bps",
                                "timing_mean": "timing bps", "tracking_mean": "tracking pp"})
    sfmt = {"vs VWAP mean bps": "+.1f", "sd bps": ".1f", "vs arrival mean bps": "+.1f", "spread bps": "+.2f",
            "timing bps": "+.1f", "tracking pp": ".1f", "days": "d"}

    out = [
        "# Post-trade analysis",
        "",
        f"Generated by `tools/analyze.py` from `results/` and the bars in `data/`. Parent order per day: "
        f"window {start_s}-{end_s} IST. Cost is in basis points of the benchmark, signed so that "
        f"**positive = worse** (paid more on a buy, received less on a sell).",
        "",
        "## Check against the C++ run",
        "",
        ("All benchmarks (market VWAP, arrival mid), average fill prices, quantities and order counts were "
         "recomputed here from the raw bars and fills and **match the C++ numbers to the paisa**."
         if not problems else "**MISMATCHES** between this script and the C++ run:\n\n" +
                              "\n".join(f"- {p}" for p in problems)),
        "",
        f"## Summary ({len(paired['days'])} days on which both algos ran)",
        "",
        md_table(s, sfmt),
        "",
        "- **spread bps**: buys fill at the ask, which is half a (synthetic) spread above the price the "
        "market VWAP is built from, so every buy starts this far behind. **timing bps** is the rest: "
        "whether the algo happened to buy more when the price was low.",
        "- **tracking pp**: average gap, in percentage points, between the share of the order done and the "
        "share of the day's volume traded so far. This is what a VWAP algo tries to keep at zero.",
        "",
        f"VWAP minus TWAP cost, day by day: mean {paired['cost_diff_mean']:+.1f} bps, "
        f"t = {paired['cost_diff_t']:.2f} over {len(paired['days'])} days. "
        f"VWAP tracked the volume curve more closely on {paired['tracking_wins']} of {len(paired['days'])} days "
        f"(VWAP minus TWAP tracking gap: {paired['tracking_diff_mean']:+.1f} pp; positive = VWAP further from "
        f"the market's volume curve).",
        "",
        "## Per day",
        "",
        md_table(days, day_fmt),
        "",
        "## Charts",
        "",
        "![cost vs VWAP](plots/cost_vs_vwap.png)",
        "",
        "![volume tracking](plots/volume_tracking.png)",
        "",
        "![fills](plots/fills_by_day.png)",
        "",
    ]
    if latency is not None:
        lat = latency.copy()
        out += ["## Latency (last `--latency` run, nanoseconds)", "",
                md_table(lat[["stage", "count", "p50_ns", "p90_ns", "p99_ns", "max_ns"]],
                         {c: ",d" for c in ["count", "p50_ns", "p90_ns", "p99_ns", "max_ns"]}), ""]
    # Keep the hand-maintained benchmark section (between the markers) across regenerations.
    kept = preserved_measurements(path)
    if kept:
        out += [kept, ""]
    path.write_text("\n".join(out), encoding="utf-8", newline="\n")


MEASURE_BEGIN = "<!-- measurements:begin -->"
MEASURE_END = "<!-- measurements:end -->"


def preserved_measurements(path: Path) -> str:
    """The text between the measurement markers in the existing report, markers included."""
    if not path.exists():
        return ""
    text = path.read_text(encoding="utf-8")
    start, end = text.find(MEASURE_BEGIN), text.find(MEASURE_END)
    return text[start:end + len(MEASURE_END)] if 0 <= start < end else ""


# --------------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", default="data/RELIANCE_1m.csv")
    ap.add_argument("--results", default="results")
    ap.add_argument("--start", default="09:30", help="window start used by the C++ run (HH:MM IST)")
    ap.add_argument("--end", default="15:00", help="window end used by the C++ run (HH:MM IST)")
    ap.add_argument("--half-spread", type=float, default=0.05, help="synthetic half spread in Rs (C++: 5 paise)")
    args = ap.parse_args()

    results = Path(args.results)
    plots = results / "plots"
    plots.mkdir(parents=True, exist_ok=True)
    start, end = parse_hhmm(args.start), parse_hhmm(args.end)

    bars = load_bars(Path(args.data))
    fills = load_fills(results)
    days_csv = pd.read_csv(results / "algo_days.csv", dtype={"date": str})
    res, curves, problems = analyse(bars, fills, days_csv, start, end, round(args.half_spread * 100))
    summary, paired = summarise(res)
    lat_path = results / "latency.csv"
    latency = pd.read_csv(lat_path) if lat_path.exists() else None

    dates = sorted(res.date.unique())
    plot_fills(bars, fills, dates, start, end, plots / "fills_by_day.png")
    plot_costs(res, plots / "cost_vs_vwap.png")
    plot_tracking(curves, res, plots / "volume_tracking.png")
    write_report(res, summary, paired, problems, latency, results / "analysis.md", args.start, args.end)

    pd.set_option("display.width", 140)
    print(summary.to_string(index=False, float_format=lambda v: f"{v:+.2f}"))
    print(f"\nVWAP - TWAP cost: {paired['cost_diff_mean']:+.2f} bps (t = {paired['cost_diff_t']:.2f}, "
          f"{len(paired['days'])} days); VWAP tracked volume better on {paired['tracking_wins']} days")
    print("written: results/analysis.md, results/plots/{fills_by_day,cost_vs_vwap,volume_tracking}.png")
    if problems:
        print("\nMISMATCH vs C++:", *problems, sep="\n  ")
        return 1
    print("all recomputed numbers match the C++ run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
