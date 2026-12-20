#!/usr/bin/env bash
# AddressSanitizer + UndefinedBehaviorSanitizer run (upgrade Phase 9). A separate correctness build
# (-DOMS_ASAN=ON) on a native Linux file system, never used for timings. Runs every CTest suite,
# then the real-data programs in the configurations the regression uses, plus the threaded
# pipeline, the sharded desk and a two-process UDP/TCP run (sockets, recovery, reconnect paths).
# usage: tools/asan_tests.sh [build dir, default ~/mini_oms_asan]   (exit 1 on any report)
set -u
SRC=$(cd "$(dirname "$0")/.." && pwd)
B=${1:-$HOME/mini_oms_asan}
mkdir -p "$B/src"
(cd "$SRC" && tar --exclude=./build --exclude='./build-*' --exclude=./.venv --exclude=./.git -cf - .) | (cd "$B/src" && tar xf -)
cmake -S "$B/src" -B "$B/build" -DCMAKE_BUILD_TYPE=RelWithDebInfo -DOMS_ASAN=ON > /dev/null || exit 1
cmake --build "$B/build" -j"$(nproc)" 2>&1 | grep -E "warning|error" && exit 1
export ASAN_OPTIONS="halt_on_error=1 detect_leaks=1 strict_string_checks=1 detect_stack_use_after_return=1"
export UBSAN_OPTIONS="halt_on_error=1 print_stacktrace=1"
LOG=$(mktemp -d)
fail=0
run() {  # name, command...
    local name=$1; shift
    local t0=$SECONDS
    "$@" > "$LOG/$name.txt" 2>&1; local rc=$?
    local n; n=$(grep -cE "ERROR: (Address|Leak)Sanitizer|runtime error:" "$LOG/$name.txt")
    printf "%-44s exit %d  %3ds  reports %d\n" "$name" "$rc" $((SECONDS - t0)) "$n"
    if [ "$rc" != 0 ] || [ "$n" != 0 ]; then fail=1; sed -n '1,60p' "$LOG/$name.txt"; fi
}
cd "$B/build"
run "ctest (all suites)" ctest --output-on-failure -j"$(nproc)"
cd "$B/src"
mkdir -p results
for model in touch book; do
    run "mini_oms st $model latency" "$B/build/mini_oms" --fill-model "$model" --latency
    run "mini_oms mt $model lockstep" "$B/build/mini_oms" --threads mt --fill-model "$model" --lockstep
done
run "mini_oms book journal + risk log" "$B/build/mini_oms" --fill-model book --journal "$LOG/j" --risk-log "$LOG/risk.csv"
run "desk mt3 loss tight" "$B/build/desk" --symbols 30 --messages 60000 --threads mt --shards 3 --loss-ppm 1000 --account-gross-cr 1 --account-open 4 --quiet
"$B/build/mini_oms" --feed udp --port-b 30012 --orders tcp --order-port 30013 --fill-model book > "$LOG/net_oms.txt" 2>&1 &
m=$!
sleep 1
run "exchange (two-process, drops on A)" "$B/build/exchange" --port-b 30012 --order-port 30013 --rate 5000 --drop-a 0.05
wait $m; rc=$?
n=$(grep -cE "ERROR: (Address|Leak)Sanitizer|runtime error:" "$LOG/net_oms.txt")
printf "%-44s exit %d        reports %d\n" "mini_oms (two-process, udp + tcp)" "$rc" "$n"
if [ "$rc" != 0 ] || [ "$n" != 0 ]; then fail=1; sed -n '1,60p' "$LOG/net_oms.txt"; fi
rm -rf "$LOG"
[ $fail = 0 ] && echo "ASAN/UBSAN: no reports" || { echo "ASAN/UBSAN: FAILED"; exit 1; }
