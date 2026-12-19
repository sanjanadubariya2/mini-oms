"""Summarise results/baseline/ (written by tools/run_baseline.sh) as Markdown.

Standard library only, so it runs with the system python3 in WSL.
    python3 tools/baseline_summary.py results/baseline > results/baseline/summary.md
"""
from __future__ import annotations

import csv
import re
import statistics
import sys
from pathlib import Path

STAGES = ["md receive -> pipeline", "feed handler", "strategy", "risk check", "order send",
          "tick-to-trade", "order round trip"]


def read_latency(path: Path) -> dict[str, dict[str, int]]:
    with path.open(newline="") as f:
        return {r["stage"]: {k: int(v) for k, v in r.items() if k != "stage"} for r in csv.DictReader(f)}


def latency_table(runs: list[dict[str, dict[str, int]]], title: str) -> list[str]:
    """Median across runs of each percentile; p99 and max also as min..max across runs."""
    out = [f"### {title} ({len(runs)} runs)", "",
           "| stage | count | p50 | p90 | p99 | p99 range | p99.9 | max range |",
           "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for s in STAGES:
        rows = [r[s] for r in runs if s in r]
        if not rows:
            continue
        med = lambda k: int(statistics.median(r[k] for r in rows))  # noqa: E731
        lo_hi = lambda k: f"{min(r[k] for r in rows):,}..{max(r[k] for r in rows):,}"  # noqa: E731
        out.append(f"| {s} | {rows[0]['count']:,} | {med('p50_ns'):,} | {med('p90_ns'):,} | {med('p99_ns'):,} "
                   f"| {lo_hi('p99_ns')} | {med('p999_ns'):,} | {lo_hi('max_ns')} |")
    return out + [""]


FEED = re.compile(r"lost (\d+)")
LATE = re.compile(r"late fills: (\d+) of (\d+)")


def net_line(path: Path) -> tuple[str, list[tuple[int, int]]]:
    text = path.read_text()
    feed = next((ln for ln in text.splitlines() if ln.startswith("feed")), "feed ?")
    return feed, [(int(a), int(b)) for a, b in LATE.findall(text)]


def main() -> int:
    base = Path(sys.argv[1] if len(sys.argv) > 1 else "results/baseline")
    md = ["# Baseline summary", "", "```", (base / "environment.txt").read_text().rstrip(), "```", ""]

    md += ["## Tests", ""]
    for f in sorted((base / "tests").glob("ctest_*.txt")):
        res = next((ln for ln in f.read_text().splitlines() if "tests passed" in ln), "no result line")
        warn = (base / "tests" / f.name.replace("ctest_", "build_")).read_text().count("\n")
        md.append(f"- {f.stem[6:]}: {res.strip()}; compiler warnings/errors: {warn}")
    md += ["", "```", (base / "tests" / "flags.txt").read_text().rstrip(), "```", ""]

    md += ["## Deterministic replay", "", "```", (base / "deterministic" / "replay_check.txt").read_text().rstrip(),
           (base / "net" / "ab_rate500_noloss.check").read_text().rstrip(), "```", ""]

    md += ["## In-process latency (file feed, nanoseconds)", ""]
    for cfg in ["RelWithDebInfo", "Release", "Debug"]:
        runs = [read_latency(p) for p in sorted((base / "latency").glob(f"inproc_{cfg}_*.csv"))]
        if runs:
            md += latency_table(runs, cfg)

    md += ["## Packet loss (5% random loss per line, 2,625 ticks)", "", "| seed | one line: lost | A+B lines: lost |",
           "|---:|---:|---:|"]
    for seed in (1, 2, 3):
        one = FEED.search(net_line(base / "net" / f"loss_single_seed{seed}.txt")[0])
        ab = FEED.search(net_line(base / "net" / f"loss_ab_seed{seed}.txt")[0])
        md.append(f"| {seed} | {one.group(1) if one else '?'} | {ab.group(1) if ab else '?'} |")
    md.append("")

    md += ["## Late fills vs replay rate (two processes, RelWithDebInfo)", "",
           "| run | TWAP late | VWAP late | total | share |", "|---|---:|---:|---:|---:|"]
    names = ["rate0", "rate20000"] + sorted(p.stem for p in (base / "net").glob("rate10000_*.txt") if not p.stem.endswith("_exchange")) + ["rate2000",
                                                                                                    "rate500"]
    for n in names:
        p = base / "net" / f"{n}.txt"
        if not p.exists():
            continue
        feed, late = net_line(p)
        if feed == "feed ?":  # no market-data summary: the run aborted
            err = next((ln for ln in p.read_text().splitlines() if "error" in ln), "no output")
            md.append(f"| {n} | – | – | – | run failed: `{err.strip()}` |")
            continue
        # A late-fill line is printed only when nonzero; the totals per algo are fixed (462 / 396).
        tw = late[0] if len(late) > 0 and late[0][1] == 462 else next(((a, b) for a, b in late if b == 462), (0, 462))
        vw = next(((a, b) for a, b in late if b == 396), (0, 396))
        tot = tw[0] + vw[0]
        md.append(f"| {n} | {tw[0]} / 462 | {vw[0]} / 396 | {tot} / 858 | {tot / 858:.1%} |")
    md.append("")

    runs = [read_latency(p) for p in sorted((base / "net").glob("rate10000_*_latency.csv"))]
    if runs:
        md += ["## Two-process latency at 10,000 ticks/s (nanoseconds)", ""] + latency_table(runs, "RelWithDebInfo")
    print("\n".join(md))
    return 0


if __name__ == "__main__":
    sys.exit(main())
