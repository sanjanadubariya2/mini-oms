#!/bin/bash
# Upgrade Phase 8: hot-path cost of the TCA models. Each algo alone with --latency, three model
# settings alternated within every rep (so machine drift spreads over all of them):
#   off    = the Phase 7 settings (tools/phase7_latency.sh): no impact, no touch fills, no delay
#   models = impact 5 bp/1%, touch fills 25%  (the tools/tca_config.json defaults)
#   delay1 = models + orders delayed one bar (DelayedGateway)
# RelWithDebInfo build (./build), as in earlier phases.
#   bash tools/phase8_latency.sh [REPS] [OUT]     # default 5, results/phase8/latency_models.csv
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPS=${1:-5}
OUT=${2:-$ROOT/results/phase8/latency_models.csv}
case $OUT in /*) ;; *) OUT=$PWD/$OUT ;; esac
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
ln -s "$ROOT/data" "$WORK/data"; mkdir -p "$WORK/results"; cd "$WORK"
declare -A ARGS=([off]="" [models]="--impact-bps 5 --touch-fill-pct 25"
                 [delay1]="--impact-bps 5 --touch-fill-pct 25 --order-delay-ticks 1")
echo "rep,variant,algo,strategy_count,strategy_p50,strategy_p99,risk_p50,risk_p99,t2t_count,t2t_p50,t2t_p99" > "$OUT"
for i in $(seq 1 "$REPS"); do
  for v in off models delay1; do
    for a in twap vwap pov iceberg passive; do
      # shellcheck disable=SC2086
      "$ROOT/build/mini_oms" --algo "$a" --bar-stamp close --passive-fill through --pov-rate-bps 5 \
          --pov-max-rate-bps 15 --lookback 0 --latency ${ARGS[$v]} 2>/dev/null |
        awk -v i="$i" -v a="$a" -v v="$v" '/^stage /{for(k=1;k<=NF;k++) c[$k]=k}
          /^strategy /{sc=$(c["count"]); s50=$(c["p50"]); s99=$(c["p99"])}
          /^risk check/{r50=$(c["p50"]+1); r99=$(c["p99"]+1)}
          /^tick-to-trade/{tc=$(c["count"]); t50=$(c["p50"]); t99=$(c["p99"])}
          END{print i","v","a","sc","s50","s99","r50","r99","tc","t50","t99}' >> "$OUT"
    done
  done
done
echo "wrote $OUT"
