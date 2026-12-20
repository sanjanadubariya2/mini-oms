#!/usr/bin/env bash
# Phase 6 regression: build three configurations, run every test suite, check that the
# single-instrument program still reproduces the Phase 0 (touch) and Phase 1 (book) outputs byte
# for byte, and that the desk is deterministic (single-threaded twice, and sharded lockstep equal
# to single-threaded).
#
#   bash tools/phase6_regression.sh [OUT]      # default OUT = results/phase6/regression
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$ROOT/results/phase6/regression}
case $OUT in /*) ;; *) OUT=$ROOT/$OUT ;; esac
mkdir -p "$OUT"
RUN=$(mktemp -d)
trap 'rm -rf "$RUN"' EXIT
ln -s "$ROOT/data" "$RUN/data"
mkdir -p "$RUN/results"
declare -A DIR=([RelWithDebInfo]=build [Release]=build-release [Debug]=build-debug)
fail=0
note() { echo "$*" | tee -a "$OUT/summary.txt"; }
: > "$OUT/summary.txt"

for cfg in RelWithDebInfo Release Debug; do
  b=$ROOT/${DIR[$cfg]}
  cmake -S "$ROOT" -B "$b" -DCMAKE_BUILD_TYPE=$cfg > /dev/null
  warn=$(cmake --build "$b" -j4 2>&1 | grep -c -i "warning")
  ctest --test-dir "$b" --timeout 600 > "$OUT/ctest_$cfg.txt" 2>&1
  res=$(grep "tests passed" "$OUT/ctest_$cfg.txt")
  note "$cfg: warnings $warn; $res"
  grep -q "100% tests passed" "$OUT/ctest_$cfg.txt" || fail=1
done

B=$ROOT/build
cd "$RUN"
for model in touch book; do
  D=$RUN/$model
  mkdir -p "$D"
  "$B/mini_oms" --fill-model $model > "$D/twap_vwap_stdout.txt"
  cp results/{algo_days.csv,fills_twap.csv,fills_vwap.csv} "$D/"
  "$B/mini_oms" --fill-model $model --algo periodic > "$D/periodic_stdout.txt"
  cp results/fills.csv "$D/fills_periodic.csv"
  if [ $model = touch ]; then REF=$ROOT/results/baseline/deterministic/SHA256SUMS; else REF=$ROOT/results/phase1/book/deterministic/SHA256SUMS; fi
  if (cd "$D" && sha256sum -c --quiet "$REF") > /dev/null 2>&1; then
    note "mini_oms --fill-model $model: 6/6 files match $(realpath --relative-to="$ROOT" "$REF")"
  else
    note "mini_oms --fill-model $model: DIFFERS from $(realpath --relative-to="$ROOT" "$REF")"
    (cd "$D" && sha256sum -c "$REF") | tee -a "$OUT/summary.txt"
    fail=1
  fi
done

# Desk determinism. 50 instruments, packet loss on, so recovery is part of what must repeat.
ARGS="--symbols 50 --messages 100000 --loss-ppm 500 --quiet"
"$B/desk" $ARGS --parents-csv st1.csv > st1.txt
"$B/desk" $ARGS --parents-csv st2.csv > st2.txt
"$B/desk" $ARGS --threads mt --shards 3 --lockstep --parents-csv mt3.csv > mt3.txt
"$B/desk" $ARGS --threads mt --shards 2 --lockstep --wait spin --parents-csv mt2.csv > mt2.txt
if cmp -s st1.csv st2.csv; then note "desk st: two runs give identical per-parent results"; else note "desk st: runs DIFFER"; fail=1; fi
for m in mt3 mt2; do
  if cmp -s st1.csv $m.csv; then note "desk $m lockstep: per-parent results identical to st"; else note "desk $m lockstep: DIFFERS from st"; fail=1; fi
done
for f in st1 st2 mt3 mt2; do grep -q "invariants: ok" $f.txt || { note "desk $f: invariants FAILED"; fail=1; }; done
cp st1.csv "$OUT/desk_parents_st.csv"
[ $fail = 0 ] && note "REGRESSION OK" || note "REGRESSION FAILED"
exit $fail
