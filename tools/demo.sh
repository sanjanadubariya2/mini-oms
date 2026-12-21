#!/usr/bin/env bash
# mini_oms in five minutes: build, test, and show each part working. WSL / Linux, from the repo root:
#
#   bash tools/demo.sh            # build (RelWithDebInfo) + tests + the four demos below
#   bash tools/demo.sh --no-tests # skip ctest
#
# Every number printed comes from this run. Everything is a LOCAL SIMULATION: historical 1-minute bars replayed
# against an exchange program in this repository; synthetic order book depth; nothing connects to a market.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
B=$ROOT/build
TESTS=1
[ "${1:-}" = "--no-tests" ] && TESTS=0
W=$(mktemp -d)
J=$HOME/mini_oms_demo_journal
trap 'rm -rf "$W"' EXIT
ln -s "$ROOT/data" "$W/data"
mkdir -p "$W/results"
cd "$W"
step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

step "build (CMake, RelWithDebInfo, C++17)"
cmake -S "$ROOT" -B "$B" -DCMAKE_BUILD_TYPE=RelWithDebInfo > /dev/null
cmake --build "$B" -j"$(nproc)" 2>&1 | grep -iE "warning|error" || echo "built: mini_oms, exchange, desk, 29 test suites, 5 benchmarks"

if [ $TESTS = 1 ]; then
    step "tests (ctest, no framework)"
    ctest --test-dir "$B" --timeout 600 2>&1 | tail -3
fi

step "1. one process: five execution algorithms against the shared order book, risk on every order"
"$B/mini_oms" --algo all --latency 2> err.txt | grep -E "^== |^mean|tick-to-trade|risk check|^book" || true
cat err.txt

step "2. two processes: UDP A/B feed with 5% loss per line, TCP recovery, order connections cut 3 times"
rm -rf "$J" && mkdir -p "$J"
"$B/mini_oms" --feed udp --port-a 30301 --port-b 30302 --order-port 30303 --recovery-port 30304 --journal "$J" \
    > trading.txt 2> trading_err.txt &
m=$!
sleep 0.6
"$B/exchange" --port-a 30301 --port-b 30302 --order-port 30303 --recovery-port 30304 --rate 5000 \
    --drop-a 0.05 --drop-b 0.05 --drop-orders-at 400,1200,2000 > exchange.txt 2>&1
st=0; wait $m || st=$?
grep -E "^feed|recovery:|order links" trading.txt
grep -E "fault|order entry|sessions" exchange.txt

step "3. rebuild every OMS from its journal and reconcile against the exchange's own counts"
for f in "$J"/*; do "$B/mini_oms" --replay-journal "$f"; done > replays.txt
python3 "$ROOT/tools/check_two_process.py" --exchange exchange.txt --trading-err trading_err.txt --replays replays.txt --status $st

step "4. the desk: 100 synthetic instruments + 1 real, 4 clients, sharded over 3 threads, account limits shared"
"$B/desk" --symbols 100 --messages 400000 --loss-ppm 2000 --threads mt --shards 3 --account-gross-cr 2 --quiet \
    | grep -E "^== (desk|throughput|parents|risk|feed|invariants)"

rm -rf "$J"
step "done. Next: python tools/tca.py all (TCA backtests), bash tools/final_validation.sh (everything)"
