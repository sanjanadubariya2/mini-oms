#!/bin/bash
# Upgrade Phase 9: profile mini_oms before optimizing anything. Run from WSL / Linux.
#   bash tools/phase9_profile.sh [OUT] [BUILD_DIR] [REPS]
#   default OUT = results/phase9/profile, BUILD_DIR = build (RelWithDebInfo, -O2 -g), REPS = 5
# Needs perf and strace on PATH; ~/proftools/env.sh is sourced if present (Phase 9 installs them there
# without sudo; see docs/PERFORMANCE.md). Writes, per fill model (touch, book):
#   latency_<model>_<i>.txt   --latency stage table, REPS runs (in-process, single-threaded, file feed)
#   perfstat_<model>.txt      hardware / software counters over --repeat 40 (105,000 ticks, no clock reads)
#   perfrec_<model>.txt       flat profile: self time per symbol (cycles:u samples)
#   time_<model>.txt          /usr/bin/time -v: CPU, max RSS, context switches, page faults
# and for one two-process run (UDP feed + TCP orders, 2,000 ticks/s):
#   strace_<proc>.txt         syscall counts and time (strace -c -f)
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$ROOT/results/phase9/profile}
BUILD=${2:-build}
REPS=${3:-5}
case $OUT in /*) ;; *) OUT=$ROOT/$OUT ;; esac
[ -f "$HOME/proftools/env.sh" ] && . "$HOME/proftools/env.sh"
BIN=$ROOT/$BUILD/mini_oms
EXCH=$ROOT/$BUILD/exchange
[ -x "$BIN" ] || { echo "no $BIN"; exit 1; }
mkdir -p "$OUT"
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
ln -s "$ROOT/data" "$WORK/data"; mkdir -p "$WORK/results"; cd "$WORK"

EVENTS=task-clock,context-switches,cpu-migrations,page-faults,cycles:u,instructions:u,branches:u,branch-misses:u
EVENTS=$EVENTS,cache-references:u,cache-misses:u,L1-dcache-loads:u,L1-dcache-load-misses:u

{ echo "build $BUILD; $(uname -r); $(nproc) vCPU; $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2)"
  echo "compiler $(g++ --version | head -1)"; date; } > "$OUT/env.txt"

for model in touch book; do
  for i in $(seq 1 "$REPS"); do
    "$BIN" --fill-model "$model" --latency > "$OUT/latency_${model}_$i.txt" 2>&1
  done
  perf stat -e "$EVENTS" -r 3 -- "$BIN" --fill-model "$model" --repeat 40 > /dev/null 2> "$OUT/perfstat_$model.txt"
  perf record -q -F 4999 -e cycles:u -o "$WORK/perf.data" -- "$BIN" --fill-model "$model" --repeat 40 > /dev/null 2>&1
  perf report -i "$WORK/perf.data" --no-children --sort symbol --stdio 2> /dev/null | grep -v "^#" | grep -v "^$" \
    | head -45 > "$OUT/perfrec_$model.txt"
  /usr/bin/time -v "$BIN" --fill-model "$model" --repeat 40 > /dev/null 2> "$OUT/time_$model.txt"
done

# Two processes over the loopback network: which system calls, how many, how long.
if [ -x "$EXCH" ]; then
  strace -c -f -o "$OUT/strace_mini_oms.txt" "$BIN" --feed udp --orders tcp --port-b 30002 --fill-model book \
    > "$OUT/net_mini_oms.txt" 2>&1 &
  m=$!
  sleep 0.7
  strace -c -f -o "$OUT/strace_exchange.txt" "$EXCH" --port-b 30002 --rate 2000 > "$OUT/net_exchange.txt" 2>&1
  wait $m
fi
echo "wrote $OUT"
