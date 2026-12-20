#!/bin/bash
# Upgrade Phase 7: every execution algo run ALONE (its own process, its own book: no competition
# for the same synthetic liquidity), under the same conditions, plus variants.
#   bash tools/phase7_compare.sh [OUT]          # default OUT = results/phase7/runs
# Each run: OUT/<scenario>/<algo>/{stdout.txt, algo_metrics.csv, fills_<algo>.csv}.
# Summarise with: python tools/phase7_summary.py
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$ROOT/results/phase7/runs}
BIN=$ROOT/build-release/mini_oms
[ -x "$BIN" ] || { cmake -S "$ROOT" -B "$ROOT/build-release" -DCMAKE_BUILD_TYPE=Release >/dev/null && cmake --build "$ROOT/build-release" -j4 >/dev/null; }
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
ln -s "$ROOT/data" "$WORK/data"
mkdir -p "$WORK/results"

# Common conditions: decisions see a bar only once it has ended; resting orders fill only
# when the market trades through them; POV at 0.05% (about what 5,000 shares/day is of
# RELIANCE's window volume) with 0.15% allowed in the final 30 minutes.
BASE="--bar-stamp close --passive-fill through --pov-rate-bps 5 --pov-max-rate-bps 15 --lookback 0 --metrics 1"

run() {  # scenario algo extra-args...
  local scen=$1 algo=$2; shift 2
  local dir=$OUT/$scen/$algo
  mkdir -p "$dir"
  rm -f "$WORK"/results/*
  (cd "$WORK" && "$BIN" --algo "$algo" $BASE "$@" > "$dir/stdout.txt")
  cp "$WORK/results/algo_metrics.csv" "$WORK/results/fills_$algo.csv" "$dir/"
}

for a in twap vwap pov iceberg passive; do run base "$a"; done
for u in low high; do for a in pov iceberg passive; do run "urgency_$u" "$a" --urgency "$u"; done; done
for a in iceberg passive; do run fill_at_price "$a" --passive-fill at; done
run passive_offset1 passive --passive-offset-ticks 1
run iceberg_display500 iceberg --display 500
for p in median capped; do run "vwap_$p" vwap --profile "$p"; done
run vwap_blend50 vwap --blend-pct 50
run vwap_lookback5 vwap --lookback 5
run twap_open_stamp twap --bar-stamp open
run vwap_open_stamp vwap --bar-stamp open
echo "wrote $OUT"
