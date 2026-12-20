#!/usr/bin/env bash
# ThreadSanitizer run (upgrade Phases 5 and 6). Builds a separate copy of the project with
# -DOMS_TSAN=ON on a native Linux file system (not /mnt/c: too slow), runs the tests that
# start threads, then stress-runs the multithreaded pipeline on the real data under every
# wait policy, with 2-slot rings so every queue is full most of the time.
# usage: tools/tsan_tests.sh [build dir, default ~/mini_oms_tsan]   (exit 1 on any report)
set -u
SRC=$(cd "$(dirname "$0")/.." && pwd)
B=${1:-$HOME/mini_oms_tsan}
mkdir -p "$B/src"
(cd "$SRC" && tar --exclude=./build --exclude='./build-*' --exclude=./.venv --exclude=./.git -cf - .) | (cd "$B/src" && tar xf -)
cmake -S "$B/src" -B "$B/build" -DCMAKE_BUILD_TYPE=RelWithDebInfo -DOMS_TSAN=ON > /dev/null || exit 1
cmake --build "$B/build" -j"$(nproc)" 2>&1 | grep -E "warning|error" && exit 1
export TSAN_OPTIONS="halt_on_error=1 second_deadlock_stack=1"
LOG=$(mktemp -d)
fail=0
run() {  # name, command...
    local name=$1; shift
    local t0=$SECONDS
    "$@" > "$LOG/$name.txt" 2>&1; local rc=$?
    local races; races=$(grep -c "WARNING: ThreadSanitizer" "$LOG/$name.txt")
    printf "%-44s exit %d  %3ds  reports %d\n" "$name" "$rc" $((SECONDS - t0)) "$races"
    if [ "$rc" != 0 ] || [ "$races" != 0 ]; then fail=1; sed -n '1,60p' "$LOG/$name.txt"; fi
}
cd "$B/build"
for t in spsc_ring threaded risk matching_engine udp tcp session_recovery md_recovery journal desk account_risk multi_md; do
    run "test_$t" "./test_$t"
done
cd "$B/src"
mkdir -p results
for w in spin yield block; do
    for model in touch book; do
        run "mini_oms mt $w $model lockstep cap2" "$B/build/mini_oms" --threads mt --wait "$w" --fill-model "$model" --lockstep --queue-cap 2
        run "mini_oms mt $w $model free cap2" "$B/build/mini_oms" --threads mt --wait "$w" --fill-model "$model" --queue-cap 2
    done
    run "mini_oms mt $w book free repeat4 latency" "$B/build/mini_oms" --threads mt --wait "$w" --fill-model book --repeat 4 --latency
done
# Phase 6: the sharded desk, 1-slot request rings, both wait policies, lockstep and free-running,
# with packet loss (recovery) and binding account limits (refusals) on 3 shards.
for w in spin yield; do
    run "desk mt3 $w free ring1 loss tight" "$B/build/desk" --symbols 30 --messages 60000 --threads mt --shards 3 --wait "$w" --request-ring 1 --loss-ppm 1000 --account-gross-cr 1 --account-open 4 --quiet
    run "desk mt2 $w lockstep ring1" "$B/build/desk" --symbols 30 --messages 60000 --threads mt --shards 2 --wait "$w" --request-ring 1 --lockstep --quiet
    run "desk mt3 $w paced" "$B/build/desk" --symbols 50 --messages 20000 --threads mt --shards 3 --wait "$w" --rate 20000 --quiet
done
rm -rf "$LOG"
[ $fail = 0 ] && echo "TSAN: no reports" || { echo "TSAN: FAILED"; exit 1; }
