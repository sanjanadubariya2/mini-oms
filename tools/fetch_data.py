"""Download intraday bars from Yahoo Finance in the CSV format the C++ loader expects.

Output columns: ts_ns,datetime,open,high,low,close,volume
  ts_ns     nanoseconds since Unix epoch (UTC), what the C++ code uses
  datetime  exchange-local time (IST for .NS symbols), for humans only
  prices    rupees with exactly 2 decimals (vendor float noise rounded off)

Yahoo only keeps 1-minute bars for about the last 7 days. Older minute data
cannot be downloaded again, so commit the CSVs you fetch.

Usage:
  python tools/fetch_data.py                      # RELIANCE.NS, last 7 days, 1m
  python tools/fetch_data.py --symbol TCS.NS
"""

import argparse
import sys
from pathlib import Path

import yfinance as yf

REPO_ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--symbol", default="RELIANCE.NS")
    parser.add_argument("--period", default="7d", help="e.g. 1d, 5d, 7d (1m bars: max ~7d)")
    parser.add_argument("--interval", default="1m", help="e.g. 1m, 5m, 15m")
    parser.add_argument("--out", type=Path, help="default: data/<SYMBOL>_<interval>.csv")
    args = parser.parse_args()

    df = yf.Ticker(args.symbol).history(
        period=args.period, interval=args.interval, auto_adjust=False, prepost=False
    )
    if df.empty:
        print(f"no data returned for {args.symbol} (bad symbol, or market closed for the whole period?)",
              file=sys.stderr)
        return 1

    df = df[["Open", "High", "Low", "Close", "Volume"]].dropna()
    df = df[~df.index.duplicated(keep="first")].sort_index()

    out = args.out or REPO_ROOT / "data" / f"{args.symbol.split('.')[0]}_{args.interval}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)

    with out.open("w", newline="\n") as f:
        f.write("ts_ns,datetime,open,high,low,close,volume\n")
        for ts, row in df.iterrows():
            o, h, l, c = (round(float(row[k]), 2) for k in ("Open", "High", "Low", "Close"))
            # Rounding can't break ordering, but vendor bars occasionally have
            # open/close just outside high/low. Widen high/low instead of dropping the bar.
            h, l = max(h, o, c), min(l, o, c)
            f.write(f"{ts.value},{ts.strftime('%Y-%m-%d %H:%M:%S')},"
                    f"{o:.2f},{h:.2f},{l:.2f},{c:.2f},{int(row['Volume'])}\n")

    days = df.index.normalize().nunique()
    print(f"wrote {len(df)} bars over {days} trading day(s) to {out}")
    print(f"  {df.index[0]}  ->  {df.index[-1]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
