#!/usr/bin/env bash
# Phase 5: two processes (exchange -> UDP A/B -> mini_oms), single- vs multithreaded, at 2,000 and 10,000 ticks/s,
# orders in-process or over TCP. Counts kernel UDP drops (NoPorts + RcvbufErrors) per run.
# Writes OUTDIR/network.csv and OUTDIR/net_raw/.
# usage: tools/phase5_measure_net.sh [OUTDIR, default results/phase5] [REPS, default 3]   (needs ./build)
set -u
R=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$R/results/phase5}; REPS=${2:-3}
case $OUT in /*) ;; *) OUT=$R/$OUT ;; esac
# one run: mini_oms listens first, the exchange starts 0.5 s later
two_process() {  # outdir name rate "mini_oms args"
  local o=$1 name=$2 rate=$3 margs=$4
  local run; run=$(mktemp -d)
  ln -s "$R/data" "$run/data"; mkdir -p "$run/results"
  (cd "$run" && "$R/build/mini_oms" --feed udp --port-b 30002 $margs > "$o/$name.txt" 2> "$o/$name.err") &
  local mpid=$!
  sleep 0.5
  (cd "$run" && "$R/build/exchange" --port-b 30002 --rate "$rate" > "$o/${name}_exchange.txt" 2>&1)
  wait $mpid
  rm -rf "$run"
}
mkdir -p $OUT/net_raw
csv=$OUT/network.csv
drops() { awk '/^Udp:/{n++} n==2 && /^Udp:/{print $3+$6; exit}' /proc/net/snmp; }
echo "rate,orders,config,rep,ticks,lost,kernel_udp_drops,t2t_p50,t2t_p95,t2t_p99,t2t_max,cores,risk_rejects,late_fill_orders" > $csv
for rate in 2000 10000; do
 for orders in sim tcp; do
  for cfg in st mt_spin mt_yield mt_block; do
   case $cfg in st) a="--threads st";; *) a="--threads mt --wait ${cfg#mt_}";; esac
   [ $orders = tcp ] && a="$a --orders tcp"
   for rep in $(seq 1 $REPS); do
     name=${rate}_${orders}_${cfg}_$rep
     b=$(drops)
     two_process $OUT/net_raw $name $rate "$a --fill-model book --latency --perf"
     d=$(( $(drops) - b ))
     f=$OUT/net_raw/$name.txt
     row=$(awk '
       /^data /{for(i=1;i<=NF;i++) if($i=="ticks"){t=$(i-1)}}
       /^feed +packets/{for(i=1;i<=NF;i++) if($i=="lost"){l=$(i+1)}}
       /^tick-to-trade /{p50=$3;p95=$5;p99=$6;mx=$8}
       /cores busy on average/{for(i=1;i<=NF;i++) if($i=="cores"){c=$(i-1)}}
       /risk rejects/{rr+=$2}
       /late fills/{for(i=1;i<=NF;i++) if($i ~ /^[0-9]+$/){lf=$i; break}}
       END{printf "%s,%s,DROPS,%s,%s,%s,%s,%s,%d,%s\n",t,l,p50,p95,p99,mx,c,rr+0,lf}' $f)
     echo "$rate,$orders,$cfg,$rep,${row/DROPS/$d}" >> $csv
   done
  done
 done
done
column -s, -t < $csv
