#!/usr/bin/env bash
# Phase 6 scaling benchmark: the desk with 1, 10, 50, 100 and 500 SYNTHETIC instruments
# (Zipf-skewed rates, 2 parents per instrument, 4 clients), single-threaded and sharded.
#
#   bash tools/phase6_scaling.sh [OUT] [REPS]     # default OUT = results/phase6, REPS = 3
#
# Two kinds of run, each REPS times:
#   unpaced  500,000 updates as fast as possible -> throughput, CPU, memory, queue occupancy
#   paced    200,000 updates at 20,000 packets/s -> tick-to-send latency, start delay, fairness
# Release build, binaries copied to /tmp (running from /mnt/c adds start-up time, see Phase 5).
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$ROOT/results/phase6}
case $OUT in /*) ;; *) OUT=$ROOT/$OUT ;; esac
REPS=${2:-3}
mkdir -p "$OUT/raw"
CSV=$OUT/scaling.csv
rm -f "$CSV" "$OUT/pressure.csv"
echo "label,symbols,load1,idle_cpu_pressure_pct,waited_s" > "$OUT/pressure.csv"
# Outside load guard. Before each run: CPU pressure (PSI "some") over one second while this script is
# idle, i.e. load from OTHER processes. Wait (up to 60 s) until it is below 10%, then record it, so a run
# disturbed by outside load can be found in pressure.csv instead of being trusted silently.
idle_pressure() {
  local a b; a=$(sed -n '1s/.*total=\([0-9]*\).*/\1/p' /proc/pressure/cpu); sleep 1
  b=$(sed -n '1s/.*total=\([0-9]*\).*/\1/p' /proc/pressure/cpu); echo $(( (b - a) / 10000 ))
}
psi() {
  local p w=0; p=$(idle_pressure)
  while [ "$p" -ge 10 ] && [ $w -lt 60 ]; do sleep 4; w=$((w + 5)); p=$(idle_pressure); done
  echo "$1,$2,$(cut -d' ' -f1 /proc/loadavg),$p,$w" >> "$OUT/pressure.csv"
}
BIN=$(mktemp -d)
trap 'rm -rf "$BIN"' EXIT
cmake -S "$ROOT" -B "$ROOT/build-release" -DCMAKE_BUILD_TYPE=Release > /dev/null
cmake --build "$ROOT/build-release" -j4 --target desk > /dev/null
cp "$ROOT/build-release/desk" "$BIN/desk"

{
  echo "date: $(date -Is)"
  echo "kernel: $(uname -r)"
  echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //'), $(nproc) vCPUs"
  echo "compiler: $(c++ --version | head -1)"
  echo "build: Release (-O3 -DNDEBUG)"
  echo "load before: $(cut -d' ' -f1-3 /proc/loadavg)"
} > "$OUT/environment.txt"

MODES=("st" "mt --shards 2" "mt --shards 3")
COMMON="--no-historical --clients 4 --parents-per-symbol 2 --qty 1000 --quiet --csv $CSV"
for rep in $(seq "$REPS"); do
  for n in 1 10 50 100 500; do
    for mode in "${MODES[@]}"; do
      tag=$(echo "$mode" | tr -d ' -' | sed 's/shards/k/')
      psi "unpaced_${tag}_r$rep" $n
      "$BIN/desk" --symbols $n --messages 500000 --threads $mode $COMMON --label "unpaced_${tag}_r$rep" \
        > "$OUT/raw/unpaced_n${n}_${tag}_r$rep.txt" 2>&1 || echo "FAILED unpaced n=$n $mode rep $rep"
      psi "paced_${tag}_r$rep" $n
      "$BIN/desk" --symbols $n --messages 200000 --rate 20000 --threads $mode $COMMON --label "paced_${tag}_r$rep" \
        > "$OUT/raw/paced_n${n}_${tag}_r$rep.txt" 2>&1 || echo "FAILED paced n=$n $mode rep $rep"
    done
  done
done
echo "load after: $(cut -d' ' -f1-3 /proc/loadavg)" >> "$OUT/environment.txt"
echo "wrote $CSV ($(($(wc -l < "$CSV") - 1)) runs)"
