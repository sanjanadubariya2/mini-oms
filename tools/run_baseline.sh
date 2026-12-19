#!/usr/bin/env bash
# Reproducible baseline: builds three configurations, runs every test suite, captures the
# deterministic outputs, and repeats the latency / packet-loss / late-fill measurements.
#
#   bash tools/run_baseline.sh            # from the project root, in WSL/Linux
#   REPS=5 bash tools/run_baseline.sh     # repetitions per timing measurement (default 5)
#
# Writes results/baseline/ (raw outputs + summary.md). Runs the programs in a scratch
# directory, so the committed results/ files are not touched.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$ROOT/results/baseline
REPS=${REPS:-5}

RUN=$(mktemp -d)
trap 'rm -rf "$RUN"' EXIT
ln -s "$ROOT/data" "$RUN/data"   # same relative data path as a normal run, so outputs compare byte for byte

rm -rf "$OUT"
mkdir -p "$OUT"/{tests,deterministic,latency,net}

declare -A DIR=([RelWithDebInfo]=build [Release]=build-release [Debug]=build-debug)
CONFIGS=(RelWithDebInfo Release Debug)

log() { printf '\n### %s\n' "$*"; }

# ---------------------------------------------------------------- environment
{
  echo "date:      $(date -Iseconds)"
  echo "commit:    $(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null) $(git -C "$ROOT" status --porcelain 2>/dev/null | grep -q . && echo '(dirty)')"
  echo "kernel:    $(uname -srm)"
  echo "os:        $(. /etc/os-release && echo "$PRETTY_NAME")"
  echo "cpu:       $(lscpu | sed -n 's/^Model name: *//p')"
  echo "vcpus:     $(nproc)"
  echo "memory:    $(free -g | awk '/^Mem:/ {print $2 " GiB"}')"
  echo "clock src: $(cat /sys/devices/system/clocksource/clocksource0/current_clocksource)"
  echo "compiler:  $(g++ --version | head -1)"
  echo "cmake:     $(cmake --version | head -1)"
  echo "reps:      $REPS"
} > "$OUT/environment.txt"
cat "$OUT/environment.txt"

# ---------------------------------------------------------------- build + test
for cfg in "${CONFIGS[@]}"; do
  log "build + ctest: $cfg"
  b=$ROOT/${DIR[$cfg]}
  cmake -S "$ROOT" -B "$b" -DCMAKE_BUILD_TYPE="$cfg" > /dev/null
  grep -E '^CMAKE_CXX_FLAGS_'"$(echo "$cfg" | tr a-z A-Z)"':' "$b/CMakeCache.txt" >> "$OUT/tests/flags.txt"
  cmake --build "$b" -j 2>&1 | grep -Ei 'warning|error' > "$OUT/tests/build_$cfg.txt"
  echo "warnings/errors: $(wc -l < "$OUT/tests/build_$cfg.txt")"
  ctest --test-dir "$b" 2>&1 | tail -n 25 > "$OUT/tests/ctest_$cfg.txt"
  grep -E 'tests passed|Total Test' "$OUT/tests/ctest_$cfg.txt"
done

# Run a binary of configuration $1 in the scratch directory.
run_in() { local cfg=$1; shift; (cd "$RUN" && mkdir -p results && "$ROOT/${DIR[$cfg]}/$@"); }

# ---------------------------------------------------------------- deterministic outputs
log "deterministic replay (file feed, in-process exchange)"
D=$OUT/deterministic
run_in RelWithDebInfo mini_oms > "$D/twap_vwap_stdout.txt"
cp "$RUN"/results/{algo_days.csv,fills_twap.csv,fills_vwap.csv} "$D/"
run_in RelWithDebInfo mini_oms --algo periodic > "$D/periodic_stdout.txt"
cp "$RUN/results/fills.csv" "$D/fills_periodic.csv"
(cd "$D" && sha256sum ./*.txt ./*.csv > SHA256SUMS)

for cfg in "${CONFIGS[@]}"; do
  for i in 1 2; do
    run_in "$cfg" mini_oms > "$RUN/again.txt"
    if cmp -s "$RUN/again.txt" "$D/twap_vwap_stdout.txt" && cmp -s "$RUN/results/fills_twap.csv" "$D/fills_twap.csv" \
       && cmp -s "$RUN/results/fills_vwap.csv" "$D/fills_vwap.csv"; then
      echo "$cfg run $i: identical" | tee -a "$D/replay_check.txt"
    else
      echo "$cfg run $i: DIFFERS" | tee -a "$D/replay_check.txt"
    fi
  done
done
# the committed reference from Phase 3 (CRLF, no final newline in the original)
if diff --strip-trailing-cr <(cat "$ROOT/results/phase3.txt"; echo) "$D/twap_vwap_stdout.txt" > /dev/null; then
  echo "matches results/phase3.txt" | tee -a "$D/replay_check.txt"
else
  echo "DIFFERS from results/phase3.txt" | tee -a "$D/replay_check.txt"
fi

# ---------------------------------------------------------------- in-process latency
for cfg in "${CONFIGS[@]}"; do
  log "in-process latency: $cfg x $REPS"
  for i in $(seq "$REPS"); do
    run_in "$cfg" mini_oms --latency > /dev/null
    cp "$RUN/results/latency.csv" "$OUT/latency/inproc_${cfg}_$i.csv"
  done
done

# ---------------------------------------------------------------- two processes
# net_run NAME RATE "exchange args" "mini_oms args"
net_run() {
  local name=$1 rate=$2 ex=$3 mo=$4
  (cd "$RUN" && mkdir -p results && timeout 120 "$ROOT/build/mini_oms" --feed udp --wait-sec 10 $mo \
      > "$OUT/net/$name.txt" 2>&1) &
  local trader=$!
  sleep 0.5
  (cd "$RUN" && timeout 120 "$ROOT/build/exchange" --rate "$rate" $ex > "$OUT/net/${name}_exchange.txt" 2>&1)
  wait "$trader"
  [ -f "$RUN/results/latency.csv" ] && mv "$RUN/results/latency.csv" "$OUT/net/${name}_latency.csv"
  printf '%-22s %s | %s\n' "$name" "$(grep -h '^feed' "$OUT/net/$name.txt")" \
      "$(grep -h 'late fills' "$OUT/net/$name.txt" | sed 's/ orders filled.*//' | tr '\n' ' ')"
}

log "two processes: results identical to in-process at 500 ticks/s (A/B lines, no loss)"
net_run ab_rate500_noloss 500 "--port-b 30002" "--port-b 30002"
if diff <(sed -n '/^== TWAP  BUY/,/^written: results\/algo_days/p' "$D/twap_vwap_stdout.txt") \
        <(sed -n '/^== TWAP  BUY/,/^written: results\/algo_days/p' "$OUT/net/ab_rate500_noloss.txt") > "$OUT/net/ab_rate500_noloss.diff"; then
  echo "tables identical to the in-process run" | tee "$OUT/net/ab_rate500_noloss.check"
else
  echo "tables DIFFER from the in-process run (see .diff)" | tee "$OUT/net/ab_rate500_noloss.check"
fi

log "packet loss (5% per line, seeds 1-3)"
for seed in 1 2 3; do
  net_run "loss_single_seed$seed" 2000 "--drop-a 0.05 --seed $seed" ""
  net_run "loss_ab_seed$seed" 2000 "--port-b 30002 --drop-a 0.05 --drop-b 0.05 --seed $seed" "--port-b 30002"
done

log "late fills and network latency vs replay rate"
for rate in 0 20000 2000 500; do
  net_run "rate${rate}" "$rate" "" "--latency"
done
for i in $(seq "$REPS"); do
  net_run "rate10000_$i" 10000 "" "--latency"
done

log "summary"
python3 "$ROOT/tools/baseline_summary.py" "$OUT" | tee "$OUT/summary.md"
