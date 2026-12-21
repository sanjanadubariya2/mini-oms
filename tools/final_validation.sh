#!/usr/bin/env bash
# Final phase: validate every upgrade phase together, on the current tree.
#
#   bash tools/final_validation.sh [SECTION...]      (WSL / Linux; all sections: ~40 minutes)
#   sections: regression integration risk network concurrency desk sanitizers bench
#   (default: all of them, in that order). Results: results/final/<section>/, and one line per
#   check in results/final/summary.txt ("PASS name" / "FAIL name"). Exit 1 if any check failed.
#
# The strategy backtests and the TCA reconciliation run from Windows / any Python with pandas:
#   python tools/tca.py all --out results/final/tca
#
# Nothing here suppresses a failure: a check that fails is reported FAIL and the script exits 1.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$ROOT/results/final
B=$ROOT/build
BIN=$B/mini_oms
EXCH=$B/exchange
DESK=$B/desk
SECTIONS=${*:-regression integration risk network concurrency desk sanitizers bench}
mkdir -p "$OUT"
RUN=$(mktemp -d)
J=$HOME/final_journals  # journals on the Linux file system (on /mnt/c each record is ~0.5 ms)
trap 'rm -rf "$RUN"' EXIT
ln -s "$ROOT/data" "$RUN/data"
mkdir -p "$RUN/results"
cd "$RUN" || exit 1
fail=0
result() {  # name status [detail]   (sets fail outside any pipeline: a subshell would lose it)
    local line
    if [ "$2" = 0 ]; then line="PASS $1${3:+  ($3)}"; else line="FAIL $1${3:+  ($3)}"; fail=1; fi
    echo "$line" | tee -a "$OUT/summary.txt"
}
build() {
    cmake -S "$ROOT" -B "$B" -DCMAKE_BUILD_TYPE=RelWithDebInfo > /dev/null && cmake --build "$B" -j4 > /dev/null 2>&1
}

# inproc NAME DIR ARGS... : one in-process run; passes if it exits 0 and reports its invariants ok.
inproc() {
    local name=$1 dir=$2; shift 2
    mkdir -p "$dir"
    rm -f "$RUN"/results/*
    "$BIN" "$@" > "$dir/$name.txt" 2> "$dir/$name.err"
    local st=$?
    local f
    for f in "$RUN"/results/*.csv; do [ -f "$f" ] && mv "$f" "$dir/$(basename "$f" .csv)_$name.csv"; done
    grep -q "^invariants: ok" "$dir/$name.err" && ! grep -q "INVARIANTS BROKEN" "$dir/$name.txt"
    local inv=$?
    [ $st = 0 ] && [ $inv = 0 ]
    result "$name" $? "exit $st, $(grep -h '^invariants' "$dir/$name.err" | head -1)"
}

# net NAME "mini_oms args" "exchange args" [checker args] : one two-process run over UDP + TCP,
# every pipeline journalled, then reconciled across the process boundary (check_two_process.py).
PA=30201 PB=30202 PO=30203 PR=30204
net() {
    local name=$1 margs=$2 xargs=$3 cargs=${4:-}
    local d=$OUT/network/$name
    mkdir -p "$d"
    rm -rf "$J" && mkdir -p "$J"
    rm -f "$RUN"/results/*
    # shellcheck disable=SC2086
    "$BIN" --feed udp --port-a $PA --port-b $PB --order-port $PO --journal "$J" $margs > "$d/trading.txt" 2> "$d/trading_err.txt" &
    local m=$!
    sleep 0.6
    # shellcheck disable=SC2086
    "$EXCH" --port-a $PA --port-b $PB --order-port $PO --recovery-port $PR $xargs > "$d/exchange.txt" 2>&1
    wait $m
    local st=$?
    for f in "$J"/*; do "$BIN" --replay-journal "$f"; done > "$d/replays.txt" 2>&1
    # shellcheck disable=SC2086
    python3 "$ROOT/tools/check_two_process.py" --exchange "$d/exchange.txt" --trading-err "$d/trading_err.txt" \
        --replays "$d/replays.txt" --status $st $cargs > "$d/check.txt" 2>&1
    result "network $name" $? "$(grep -c '^ok' "$d/check.txt") checks ok, $(grep -c '^FAIL' "$d/check.txt") failed"
}

same() {  # name file-a file-b
    cmp -s "$2" "$3"
    result "$1" $? "$(basename "$2") vs $(basename "$3")"
}

[ $# = 0 ] && : > "$OUT/summary.txt"  # a full run starts the summary afresh; a section run appends
echo "final validation $(date -u +%FT%TZ), tree $(git -C "$ROOT" rev-parse --short HEAD) + uncommitted changes" | tee -a "$OUT/summary.txt"
build || { result build 1; exit 1; }

for sec in $SECTIONS; do
echo "== $sec" | tee -a "$OUT/summary.txt"
case $sec in
regression)
    # Three build configurations x every ctest suite, the Phase 0 / Phase 1 byte-for-byte
    # outputs, desk determinism (st twice, sharded lockstep == st).
    mkdir -p "$OUT/regression"
    bash "$ROOT/tools/phase6_regression.sh" "$OUT/regression" > "$OUT/regression/log.txt" 2>&1
    result "regression (3 builds x ctest, checksums, desk determinism)" $? "$(tail -1 "$OUT/regression/summary.txt")"
    sed 's/^/    /' "$OUT/regression/summary.txt" | tee -a "$OUT/summary.txt" > /dev/null ;;

integration)
    D=$OUT/integration
    for m in book touch; do
        inproc "all_${m}" "$D" --algo all --fill-model $m --metrics 1
        inproc "all_${m}_again" "$D" --algo all --fill-model $m --metrics 1
        same "deterministic replay: all five algos, $m, two runs" "$D/algo_days_all_${m}.csv" "$D/algo_days_all_${m}_again.csv"
        for a in twap vwap pov iceberg passive; do
            same "deterministic replay: fills_$a, $m" "$D/fills_${a}_all_${m}.csv" "$D/fills_${a}_all_${m}_again.csv"
        done
    done
    inproc conservative "$D" --algo all --bar-stamp close --passive-fill through --pov-rate-bps 0 --profile median --blend-pct 25
    inproc sell_side "$D" --algo all --side sell --qty 3000 --urgency high
    inproc limit_price "$D" --algo all --limit 1300.00
    inproc order_delay "$D" --algo all --order-delay-ticks 3 --impact-bps 5
    inproc periodic "$D" --algo periodic
    inproc repeat10 "$D" --repeat 10 --fill-model book
    # The journal written in-process rebuilds into the same OMS state: totals equal algo_days.
    rm -rf "$J" && mkdir -p "$J"
    inproc journal "$D" --algo all --journal "$J"
    for f in "$J"/*; do "$BIN" --replay-journal "$f"; done > "$D/journal_replays.txt" 2>&1
    rebuilt=$(awk '/rebuilt OMS/ {for (i = 1; i < NF; i++) if ($i == "bought") s += $(i + 1)} END {print s + 0}' "$D/journal_replays.txt")
    filled=$(awk -F, 'NR == 1 {for (i = 1; i <= NF; i++) if ($i == "filled_qty") c = i; next} {s += $c} END {print s + 0}' "$D/algo_days_journal.csv")
    held=$(grep -c "invariants hold" "$D/journal_replays.txt")
    total=$(grep -c "rebuilt OMS" "$D/journal_replays.txt")
    [ "$rebuilt" = "$filled" ] && [ "$held" = "$total" ] && [ "$total" -gt 0 ]
    result "journal replay rebuilds every pipeline" $? "$total journals, invariants hold in $held, rebuilt bought $rebuilt == algo_days filled $filled" ;;

risk)
    D=$OUT/risk
    # One open order at a time, with a modelled 3-bar order delay so orders are still pending
    # when the next decision comes (every algo keeps at most one order open otherwise).
    inproc open_order_limit "$D" --algo all --order-delay-ticks 3 --max-open-orders 1
    n=$(grep -o '[0-9]* risk rejects' "$D/open_order_limit.txt" | awk '{s += $1} END {print s + 0}')
    [ "$n" -gt 0 ]
    result "open-order limit refuses orders (counted and reported)" $? "$n refusals"
    # A zero collar refuses every order (the touch is never exactly the last trade): nothing fills.
    inproc zero_collar "$D" --algo twap --collar-bps 0
    filled=$(awk -F, 'NR == 1 {for (i = 1; i <= NF; i++) if ($i == "filled_qty") c = i; next} {s += $c} END {print s + 0}' "$D/algo_days_zero_collar.csv")
    n=$(grep -o '[0-9]* risk rejects' "$D/zero_collar.txt" | awk '{s += $1} END {print s + 0}')
    [ "$filled" = 0 ] && [ "$n" -gt 0 ]
    result "price collar refuses every order outside it" $? "filled $filled, $n refusals"
    S=$D/kill_state.txt
    rm -f "$S"
    inproc kill_trip "$D" --algo twap --max-loss 1 --risk-state "$S"
    grep -q "kill switch TRIPPED" "$D/kill_trip.txt"
    result "loss limit trips the kill switch and persists it" $? "$(grep 'risk state' "$D/kill_trip.txt")"
    inproc kill_persists "$D" --algo twap --risk-state "$S"
    filled=$(awk -F, 'NR == 1 {for (i = 1; i <= NF; i++) if ($i == "filled_qty") c = i; next} {s += $c} END {print s + 0}' "$D/algo_days_kill_persists.csv")
    [ "$filled" = 0 ]
    result "a tripped kill switch survives a restart (no fills)" $? "filled $filled"
    "$BIN" --risk-state "$S" --reset-kill-switch "final validation" > "$D/kill_reset.txt" 2>&1
    result "kill switch reset needs an explicit command" $? "$(head -1 "$D/kill_reset.txt")"
    inproc kill_after_reset "$D" --algo twap --risk-state "$S"
    filled=$(awk -F, 'NR == 1 {for (i = 1; i <= NF; i++) if ($i == "filled_qty") c = i; next} {s += $c} END {print s + 0}' "$D/algo_days_kill_after_reset.csv")
    [ "$filled" -gt 0 ]
    result "trading resumes after the reset" $? "filled $filled" ;;

network)
    # Two processes, every pipeline journalled, reconciled across the process boundary.
    net clean_book "" "--rate 5000"
    net clean_touch "" "--rate 5000 --fill-model touch"
    net loss_both_lines "--recovery-port $PR" "--rate 5000 --drop-a 0.05 --drop-b 0.05"
    net loss_no_recovery "" "--rate 5000 --drop-a 0.05 --drop-b 0.05"
    net cuts_and_loss "--recovery-port $PR" "--rate 5000 --drop-a 0.05 --drop-b 0.05 --drop-orders-at 400,1200,2000"
    net cuts_keep_orders "--recovery-port $PR" "--rate 5000 --drop-orders-at 300,900,1500,2100 --cancel-on-disconnect 0"
    net cuts_touch "--recovery-port $PR" "--rate 5000 --fill-model touch --drop-a 0.1 --drop-orders-at 500,1000,1500,2000,2500"
    net multicast "--recovery-port $PR --mcast-a 239.255.42.1 --mcast-b 239.255.42.2" \
        "--rate 5000 --mcast-a 239.255.42.1 --mcast-b 239.255.42.2 --drop-a 0.05"
    # Small retransmission window: holes fall back to snapshots, which succeed (gap counted lost).
    net snapshot_fallback "--recovery-port $PR" "--rate 5000 --drop-a 0.3 --drop-b 0.3 --retransmit-window 4"
    # No recovery service at all: a hole both lines lost cannot be repaired, the feed is marked
    # STALE, and the documented policy is that no strategy runs (no new orders) until it is valid.
    net stale_feed "--recovery-port $PR" "--rate 5000 --drop-a 0.2 --drop-b 0.2 --recovery-port 0"
    n=$(grep -o "[0-9]* stale episode" "$OUT/network/stale_feed/trading.txt" | awk '{s += $1} END {print s + 0}')
    [ "$n" -gt 0 ]
    result "unrepairable gaps mark the feed stale" $? "$n stale episode(s): $(grep -o 'recovery: .*' "$OUT/network/stale_feed/trading.txt" | head -1)"
    net threads_mt "--threads mt --recovery-port $PR" "--rate 5000 --drop-a 0.05 --drop-b 0.05 --drop-orders-at 600,1800"
    # The pre-Phase 3 anonymous protocol cannot reconcile: what it cannot learn it reports as
    # UNCERTAIN (reservation kept), it never counts a fill twice.
    net anonymous_cuts "--order-session anonymous" "--rate 5000 --drop-orders-at 800,1600" --allow-uncertain ;;

concurrency)
    D=$OUT/concurrency
    for m in book touch; do
        inproc "st_$m" "$D" --fill-model $m
        inproc "mt_lockstep_$m" "$D" --fill-model $m --threads mt --lockstep
        same "mt lockstep == st ($m): algo_days" "$D/algo_days_st_$m.csv" "$D/algo_days_mt_lockstep_$m.csv"
        same "mt lockstep == st ($m): fills_twap" "$D/fills_twap_st_$m.csv" "$D/fills_twap_mt_lockstep_$m.csv"
        same "mt lockstep == st ($m): fills_vwap" "$D/fills_vwap_st_$m.csv" "$D/fills_vwap_mt_lockstep_$m.csv"
    done
    for w in spin yield block; do inproc "mt_free_$w" "$D" --threads mt --wait $w --queue-cap 64; done
    inproc mt_paced "$D" --threads mt --pace-tps 20000 --wait yield ;;

desk)
    D=$OUT/desk
    mkdir -p "$D"
    for n in 1 10 50 100 500; do
        msgs=$(( n < 50 ? 200000 : n * 4000 ))
        for mode in st mt; do
            a=(--symbols $n --messages $msgs --loss-ppm 500 --clients 8 --quiet)
            [ $mode = mt ] && a+=(--threads mt --shards 3)
            "$DESK" "${a[@]}" > "$D/desk_${n}_$mode.txt" 2>&1
            st=$?
            grep -q "invariants: ok" "$D/desk_${n}_$mode.txt"
            r=$?
            [ $st = 0 ]
            result "desk $n symbols $mode, 0.05% loss" $(( $? | r )) "exit $st, $(grep -o 'invariants: ok' "$D/desk_${n}_$mode.txt")"
        done
    done
    # Tight account limits shared across instruments; sparse, uneven rates; heavy loss.
    "$DESK" --symbols 100 --messages 400000 --skew 1 --loss-ppm 20000 --buffer 16 --max-attempts 1 \
        --clients 3 --account-gross-cr 1 --account-open 8 --threads mt --shards 3 --quiet > "$D/desk_tight.txt" 2>&1
    st=$?; grep -q "invariants: ok" "$D/desk_tight.txt"; r=$?
    [ $st = 0 ]
    result "desk tight account limits, 2% loss, tiny recovery buffer" $(( $? | r )) "exit $st" ;;

sanitizers)
    bash "$ROOT/tools/asan_tests.sh" > "$OUT/asan_ubsan.log" 2>&1
    result "AddressSanitizer + UndefinedBehaviorSanitizer (all suites + program runs)" $? "$(tail -1 "$OUT/asan_ubsan.log")"
    bash "$ROOT/tools/tsan_tests.sh" > "$OUT/tsan.log" 2>&1
    result "ThreadSanitizer (threaded suites + mt program runs)" $? "$(tail -1 "$OUT/tsan.log")" ;;

bench)
    # Release build: component benchmarks, then the end-to-end latency profile (5 runs per model).
    R=$ROOT/build-release
    cmake -S "$ROOT" -B "$R" -DCMAKE_BUILD_TYPE=Release > /dev/null && cmake --build "$R" -j4 > /dev/null 2>&1
    mkdir -p "$OUT/bench"
    # Run from a directory on the Linux disk: bench_recovery writes its journal to the current
    # directory, and /tmp (where $RUN lives) is tmpfs here, which would make fsync free.
    BW=$HOME/final_bench_work
    mkdir -p "$BW"
    for x in bench_book bench_risk bench_spsc bench_hotpath bench_recovery; do
        args=(); [ $x = bench_hotpath ] && args=(--data "$ROOT/data/RELIANCE_1m.csv")
        (cd "$BW" && "$R/$x" "${args[@]}") > "$OUT/bench/$x.txt" 2>&1
        result "bench $x (Release)" $?
    done
    rm -rf "$BW"
    bash "$ROOT/tools/phase9_profile.sh" "$OUT/bench/profile" build-release 5 > "$OUT/bench/profile.log" 2>&1
    result "latency profile (Release, 5 runs per fill model)" $? ;;
*) echo "unknown section $sec"; fail=1 ;;
esac
done
rm -rf "$J"
if [ $fail = 0 ]; then echo "FINAL VALIDATION OK" | tee -a "$OUT/summary.txt"; else echo "FINAL VALIDATION FAILED" | tee -a "$OUT/summary.txt"; fi
exit $fail
