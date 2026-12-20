#!/usr/bin/env bash
# Upgrade Phase 9: the full verification chain on the final tree, one step after another so that
# no step disturbs another's timings. Each step's exit code goes to results/phase9/verify.txt.
#   bash tools/phase9_verify.sh        (from WSL / Linux; ~25 minutes)
ROOT=$(cd "$(dirname "$0")/.." && pwd)
R=$ROOT/results/phase9
cd "$ROOT" || exit 1
: > "$R/verify.txt"
step() {  # name log command...
    local name=$1 log=$2; shift 2
    "$@" > "$log" 2>&1
    echo "$name exit $?" | tee -a "$R/verify.txt"
}
step regression "$R/regression.log" bash tools/phase6_regression.sh "$R/regression"
step asan_ubsan "$R/asan.log" bash tools/asan_tests.sh
step tsan "$R/tsan.log" bash tools/tsan_tests.sh
step profile_after "$R/profile_after.log" bash tools/phase9_profile.sh "$R/after" build 5
step paired "$R/paired.log" bash tools/paired_latency.sh 8 "$R/paired"
echo VERIFYDONE >> "$R/verify.txt"
