#!/bin/bash
# Upgrade Phase 9: the performance investigations, one section each. Run from WSL / Linux.
#   bash tools/phase9_experiments.sh [SECTION...]     default: all sections below, in this order
#   OUT=dir to write elsewhere (default results/phase9/exp)
# Sections:
#   opt         compiler flags: -O0 / -O1 / -O2 / -O3 / -O3 -march=native / -O3 -flto / -O2 -fno-inline
#               (builds in ~/p9builds on ext4); tick-to-trade, micro-benchmarks, binary size, and a
#               checksum of the fills to prove every variant computes the same thing
#   affinity    unpinned vs taskset -c 3: tick-to-trade tail, context switches, CPU migrations
#   wait        single-threaded vs --threads mt with spin / yield / block, paced at 2,000 ticks/s:
#               latency vs CPU time and context switches (busy polling vs sleeping)
#   nagle       two processes over TCP with TCP_NODELAY (default) vs Nagle (MINI_OMS_TCP_NAGLE=1)
#   logging     the order journal (one write() per order event) on ext4 vs no journal
#   throughput  ticks/s in one process as the replay grows; two processes as the UDP rate rises
#   wake        sleeping vs spinning between ticks: paced file feed (--pace-wait sleep|spin) and
#               two processes over UDP + TCP (--rx-wait poll|spin); per-stage p50s and CPU use
# Latency numbers are from the in-process --latency stages (RelWithDebInfo build, as in earlier phases).
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-$ROOT/results/phase9/exp}
case $OUT in /*) ;; *) OUT=$ROOT/$OUT ;; esac
SECTIONS=${*:-opt affinity wait nagle logging throughput}
[ -f "$HOME/proftools/env.sh" ] && . "$HOME/proftools/env.sh"
mkdir -p "$OUT"
cmake --build "$ROOT/build" -j4 > /dev/null 2>&1 || { echo "build failed"; exit 1; }
BIN=$ROOT/build/mini_oms
EXCH=$ROOT/build/exchange
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
ln -s "$ROOT/data" "$WORK/data"; mkdir -p "$WORK/results"; cd "$WORK"

# stage FILE NAME -> p50,p99,p99.9,max of that --latency row
stage() { awk -v s="$2" 'index($0, s) == 1 {print $(NF-5)","$(NF-2)","$(NF-1)","$NF; exit}' "$1"; }
fills_sha() { cat results/fills_*.csv 2>/dev/null | sha256sum | cut -c1-12; }

two_process() {  # out-file rate "mini_oms args"
  local o=$1 rate=$2 margs=$3
  # shellcheck disable=SC2086
  "$BIN" --feed udp --port-b 30002 $margs > "$o" 2>&1 &
  local m=$!
  sleep 0.6
  "$EXCH" --port-b 30002 --rate "$rate" > "$o.exchange" 2>&1
  wait $m
}

for sec in $SECTIONS; do
case $sec in
opt)
  B=$HOME/p9builds
  V=("O0:-O0" "O1:-O1" "O2:-O2" "O3:-O3" "O3-native:-O3 -march=native" "O3-lto:-O3 -flto" "O2-noinline:-O2 -fno-inline")
  echo "variant,flags,binary_bytes,model,rep,t2t_p50,t2t_p99,t2t_p999,t2t_max,refresh_ns,codec_ns,oms_ns,fills_sha" > "$OUT/opt.csv"
  for v in "${V[@]}"; do
    name=${v%%:*}; flags=${v#*:}; lf=""; [[ $flags == *flto* ]] && lf="-flto"
    cmake -S "$ROOT" -B "$B/$name" -DCMAKE_BUILD_TYPE=None -DCMAKE_CXX_FLAGS="$flags -DNDEBUG" \
      -DCMAKE_EXE_LINKER_FLAGS="$lf" > /dev/null
    cmake --build "$B/$name" -j4 --target mini_oms bench_hotpath > "$OUT/build_$name.log" 2>&1 || { echo "$name: build failed"; continue; }
    size=$(stat -c %s "$B/$name/mini_oms")
    hb=$("$B/$name/bench_hotpath" --n 100000)
    col() { echo "$hb" | awk -F'|' -v p="$1" 'index($2, p) {gsub(/ /, "", $4); print $4; exit}'; }
    refresh=$(col "synthetic refresh"); codec=$(col "StreamDecoder"); oms=$(col "OMS: new order")
    for model in touch book; do
      for rep in 1 2 3; do
        rm -f results/*
        "$B/$name/mini_oms" --fill-model "$model" --latency > lat.txt 2>&1
        echo "$name,\"$flags\",$size,$model,$rep,$(stage lat.txt tick-to-trade),$refresh,$codec,$oms,$(fills_sha)" >> "$OUT/opt.csv"
      done
    done
  done ;;
affinity)
  echo "mode,rep,t2t_p50,t2t_p99,t2t_p999,t2t_max,context_switches,cpu_migrations" > "$OUT/affinity.csv"
  for rep in 1 2 3 4 5; do
    for mode in free pinned; do
      pre=(); [ $mode = pinned ] && pre=(taskset -c 3)
      "${pre[@]}" perf stat -x, -e context-switches,cpu-migrations -o ps.txt -- "$BIN" --fill-model book --latency --repeat 10 > lat.txt 2>&1
      cs=$(awk -F, '$3 ~ /context-switches/ {print $1}' ps.txt); mg=$(awk -F, '$3 ~ /cpu-migrations/ {print $1}' ps.txt)
      echo "$mode,$rep,$(stage lat.txt tick-to-trade),$cs,$mg" >> "$OUT/affinity.csv"
    done
  done ;;
wait)
  echo "config,rep,t2t_p50,t2t_p99,t2t_p999,t2t_max,cpu_pct,user_s,sys_s,voluntary_cs,involuntary_cs,elapsed_s" > "$OUT/wait.csv"
  for rep in 1 2 3; do
    for cfg in st mt_spin mt_yield mt_block; do
      case $cfg in st) a=(--threads st);; *) a=(--threads mt --wait "${cfg#mt_}");; esac
      /usr/bin/time -f "%P,%U,%S,%w,%c,%e" -o tm.txt "$BIN" --fill-model book --pace-tps 2000 "${a[@]}" --latency > lat.txt 2>&1
      echo "$cfg,$rep,$(stage lat.txt tick-to-trade),$(tr -d '%' < tm.txt)" >> "$OUT/wait.csv"
    done
  done ;;
nagle)
  echo "nagle,rep,t2t_p50,t2t_p99,t2t_p999,t2t_max,rtt_p50,rtt_p99,rtt_p999,rtt_max" > "$OUT/nagle.csv"
  for rep in 1 2 3; do
    for nagle in 0 1; do
      export MINI_OMS_TCP_NAGLE=$nagle
      two_process "$WORK/net.txt" 2000 "--orders tcp --fill-model book --latency"
      echo "$nagle,$rep,$(stage net.txt tick-to-trade),$(stage net.txt 'order round trip')" >> "$OUT/nagle.csv"
      cp net.txt "$OUT/nagle_${nagle}_$rep.txt"
    done
  done
  unset MINI_OMS_TCP_NAGLE ;;
logging)
  J=$HOME/p9journal
  echo "journal,rep,t2t_p50,t2t_p99,t2t_p999,t2t_max,send_p50,send_p99,send_p999,send_max" > "$OUT/logging.csv"
  for rep in 1 2 3 4 5; do
    for j in off on; do
      rm -rf "$J"; a=(); [ $j = on ] && a=(--journal "$J")
      "$BIN" --fill-model book --latency "${a[@]}" > lat.txt 2>&1
      echo "$j,$rep,$(stage lat.txt tick-to-trade),$(stage lat.txt 'order send')" >> "$OUT/logging.csv"
    done
  done
  rm -rf "$J" ;;
throughput)
  echo "mode,model,repeat,ticks,elapsed_s,user_s,max_rss_kb,ticks_per_s" > "$OUT/throughput.csv"
  for model in touch book; do
    for r in 1 10 100; do
      /usr/bin/time -f "%e,%U,%M" -o tm.txt "$BIN" --fill-model "$model" --repeat "$r" > /dev/null 2>&1
      IFS=, read -r e u m < tm.txt
      t=$((2625 * r))
      echo "in-process,$model,$r,$t,$e,$u,$m,$(awk -v t=$t -v e="$e" 'BEGIN{printf "%.0f", t/e}')" >> "$OUT/throughput.csv"
    done
  done
  echo "rate,rep,line_a_packets,lost,t2t_p50,t2t_p99,t2t_p999,t2t_max,late_fill_orders" > "$OUT/net_rate.csv"
  for rate in 2000 10000 50000 200000; do
    for rep in 1 2; do
      two_process "$WORK/net.txt" "$rate" "--fill-model book --latency"
      row=$(awk '/^feed +packets/{for(i=1;i<=NF;i++){if($i=="A")p=$(i+1); if($i=="lost")l=$(i+1)}}
                 /^late fills:/{lf+=$3}
                 END{printf "%s,%s|%d", p, l, lf}' net.txt)
      echo "$rate,$rep,${row%%|*},$(stage net.txt tick-to-trade),${row##*|}" >> "$OUT/net_rate.csv"
      cp net.txt "$OUT/net_${rate}_$rep.txt"
    done
  done ;;
wake)
  p50() { awk -v s="$2" 'index($0, s) == 1 {print $(NF-5); exit}' "$1"; }
  row() {  # file -> strategy,risk,send p50 ; t2t p50,p99,p99.9,max
    echo "$(p50 "$1" strategy),$(p50 "$1" 'risk check'),$(p50 "$1" 'order send'),$(stage "$1" tick-to-trade)"
  }
  echo "case,wait,rep,strategy_p50,risk_p50,send_p50,t2t_p50,t2t_p99,t2t_p999,t2t_max,cpu_pct" > "$OUT/wake.csv"
  for rep in 1 2 3; do
    for w in sleep spin; do
      /usr/bin/time -f "%P" -o tm.txt "$BIN" --fill-model book --pace-tps 2000 --pace-wait $w --latency > lat.txt 2>&1
      echo "paced-file-2000tps,$w,$rep,$(row lat.txt),$(tr -d '%' < tm.txt)" >> "$OUT/wake.csv"
    done
    for w in poll spin; do
      /usr/bin/time -f "%P" -o tm.txt "$BIN" --feed udp --port-b 30002 --fill-model book --rx-wait $w --latency > lat.txt 2>&1 &
      tp=$!
      sleep 0.6
      "$EXCH" --port-b 30002 --rate 2000 > /dev/null 2>&1
      wait $tp
      echo "udp-tcp-2000tps,$w,$rep,$(row lat.txt),$(tr -d '%' < tm.txt)" >> "$OUT/wake.csv"
      cp lat.txt "$OUT/wake_udp_${w}_$rep.txt"
    done
  done ;;
esac
echo "done: $sec"
done
echo EXPDONE
