#!/bin/bash
# Upgrade Phase 7: per-algo hot-path cost. Each algo alone, --latency, REPS runs each, round robin
# (so drift in machine state spreads over all algos). RelWithDebInfo build (./build), as in earlier phases.
#   bash tools/phase7_latency.sh [REPS] [OUT]     # default 5, results/phase7/latency.csv
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPS=${1:-5}
OUT=${2:-$ROOT/results/phase7/latency.csv}
case $OUT in /*) ;; *) OUT=$PWD/$OUT ;; esac
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
ln -s "$ROOT/data" "$WORK/data"; mkdir -p "$WORK/results"; cd "$WORK"
echo "rep,algo,strategy_count,strategy_p50,strategy_p99,risk_p50,risk_p99,t2t_count,t2t_p50,t2t_p99" > "$OUT"
for i in $(seq 1 "$REPS"); do
  for a in twap vwap pov iceberg passive; do
    "$ROOT/build/mini_oms" --algo "$a" --bar-stamp close --passive-fill through --pov-rate-bps 5 \
        --pov-max-rate-bps 15 --lookback 0 --latency 2>/dev/null |
      awk -v i="$i" -v a="$a" '/^stage /{for(k=1;k<=NF;k++) c[$k]=k}
        /^strategy /{sc=$(c["count"]); s50=$(c["p50"]); s99=$(c["p99"])}
        /^risk check/{r50=$(c["p50"]+1); r99=$(c["p99"]+1)}
        /^tick-to-trade/{tc=$(c["count"]); t50=$(c["p50"]); t99=$(c["p99"])}
        END{print i","a","sc","s50","s99","r50","r99","tc","t50","t99}' >> "$OUT"
  done
done
echo "wrote $OUT"
