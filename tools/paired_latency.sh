#!/usr/bin/env bash
# Paired A/B against the last commit: builds HEAD in a scratch directory and alternates it with the working-tree build,
# so both see the same machine state (battery power, background load and CPU clock drift cancel within a pair).
#   bash tools/paired_latency.sh [pairs] [out_dir]    # from the project root in WSL/Linux; needs ./build and ./build-release
# Writes latency.csv (tick-to-trade and risk-check p50/p99 per run, both fill models, RelWithDebInfo) and bench_*.txt (bench_book,
# Release, alternating) into out_dir (default results/runs/paired).
set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PAIRS=${1:-8}
OUT=${2:-$ROOT/results/runs/paired}
case $OUT in /*) ;; *) OUT=$ROOT/$OUT ;; esac
mkdir -p "$OUT"
W=$(mktemp -d); RUN=$(mktemp -d); trap 'rm -rf "$W" "$RUN"' EXIT
git -C "$ROOT" archive HEAD | tar -x -C "$W"
cmake -S "$W" -B "$W/b" -DCMAKE_BUILD_TYPE=RelWithDebInfo >/dev/null && cmake --build "$W/b" -j4 --target mini_oms >/dev/null || exit 1
cmake -S "$W" -B "$W/r" -DCMAKE_BUILD_TYPE=Release >/dev/null && cmake --build "$W/r" -j4 --target bench_book >/dev/null || exit 1
HEAD_ID=$(git -C "$ROOT" rev-parse --short HEAD)
ln -s "$ROOT/data" "$RUN/data"; mkdir -p "$RUN/results"; cd "$RUN"
{
  echo "pair,build,fill_model,t2t_p50,t2t_p99,risk_p50,risk_p99"
  for i in $(seq 1 "$PAIRS"); do
    for b in head worktree; do
      bin=$W/b/mini_oms; [ $b = worktree ] && bin=$ROOT/build/mini_oms
      for m in touch book; do
        "$bin" --fill-model $m --latency 2>/dev/null | awk -v i="$i" -v b="$b" -v m="$m" \
          '/^stage /{for(k=1;k<=NF;k++) c[$k]=k} /^risk check/{r50=$(c["p50"]+1); r99=$(c["p99"]+1)} /^tick-to-trade/{t50=$(c["p50"]); t99=$(c["p99"])} END{print i","b","m","t50","t99","r50","r99}'
      done
    done
  done
} > "$OUT/latency.csv"
for i in 1 2 3; do
  "$W/r/bench_book" > "$OUT/bench_head_${HEAD_ID}_$i.txt"
  "$ROOT/build-release/bench_book" > "$OUT/bench_worktree_$i.txt"
done
echo "head = $HEAD_ID; written to $OUT"
