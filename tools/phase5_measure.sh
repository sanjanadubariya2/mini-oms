#!/usr/bin/env bash
# Phase 5: single- vs multithreaded file replay (book model). Paced at 1,000 / 5,000 / 20,000 ticks/s (--repeat 2)
# and unpaced (--repeat 8), each configuration REPS times. Writes OUTDIR/pipeline.csv and OUTDIR/raw/.
# usage: tools/phase5_measure.sh [OUTDIR, default results/phase5] [REPS, default 3]   (needs ./build)
set -u
R=$(cd "$(dirname "$0")/.." && pwd)
OUT=${1:-$R/results/phase5}; REPS=${2:-3}
case $OUT in /*) ;; *) OUT=$R/$OUT ;; esac
mkdir -p $OUT/raw
RUN=$(mktemp -d); ln -s $R/data $RUN/data; mkdir $RUN/results; cd $RUN
csv=$OUT/pipeline.csv
echo "workload,config,rep,ticks,t2t_p50,t2t_p95,t2t_p99,t2t_max,ticks_per_s,cores,ring_high_water_max,ring_full_events,risk_rejects,underfilled_days,samples_dropped" > $csv
extract() { # file -> fields after config,rep
  awk '
    /^tick-to-trade /{p50=$3;p95=$5;p99=$6;mx=$8}
    /^throughput /{for(i=1;i<=NF;i++) if($i=="="){tps=$(i+1)}; ticks=$2}
    /cores busy on average/{for(i=1;i<=NF;i++) if($i=="cores"){cores=$(i-1)}}
    mt && /^(md|feed|strategy|oms|gateway) -> / {hw=($(NF-2)+0>hw+0?$(NF-2):hw+0); full+=$(NF-3)}
    /risk rejects/{rr+=$2}
    /^20[0-9-]+ +[0-9]+\/[0-9]+/{split($2,a,"/"); if(a[1]<a[2]) uf++}
    /^== threads/{mt=1}
    /samples dropped/{x=$1; gsub(/\(/,"",x); dr+=x}
    END{if(!mt){hw="";full=""} printf "%s,%s,%s,%s,%s,%s,%s,%s,%s,%d,%d,%d\n",ticks,p50,p95,p99,mx,tps,cores,hw,full,rr+0,uf+0,dr+0}' "$1"
}
run() { # workload config args...
  local wl=$1 cfg=$2; shift 2
  for rep in $(seq 1 $REPS); do
    local f=$OUT/raw/${wl}_${cfg}_$rep.txt
    $R/build/mini_oms --fill-model book --latency --perf "$@" > $f 2>&1 || echo "FAILED $wl $cfg $rep"
    echo "$wl,$cfg,$rep,$(extract $f)" >> $csv
  done
}
for rate in 1000 5000 20000; do
  wl=paced$rate
  run $wl st         --threads st --pace-tps $rate --repeat 2
  run $wl mt_spin    --threads mt --wait spin  --pace-tps $rate --repeat 2
  run $wl mt_yield   --threads mt --wait yield --pace-tps $rate --repeat 2
  run $wl mt_block   --threads mt --wait block --pace-tps $rate --repeat 2
  run $wl mt_block_pinned --threads mt --wait block --cpus 0,1,2,3,3 --pace-tps $rate --repeat 2
done
wl=unpaced
run $wl st         --threads st --repeat 8
run $wl mt_spin    --threads mt --wait spin  --repeat 8
run $wl mt_yield   --threads mt --wait yield --repeat 8
run $wl mt_block   --threads mt --wait block --repeat 8
run $wl mt_block_lockstep --threads mt --wait block --lockstep --repeat 8
rm -rf $RUN
column -s, -t < $csv
