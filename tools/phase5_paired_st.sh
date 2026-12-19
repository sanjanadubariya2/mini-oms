#!/usr/bin/env bash
# Phase 5: paired single-threaded latency, a previous tree vs the working tree, alternating runs so both see the
# same machine state. The previous tree is a source directory (e.g. the staged Phase 4:
#   git checkout-index -a --prefix=/tmp/p4src/   ; or: git archive <commit> | tar -x -C /tmp/p4src).
# usage: tools/phase5_paired_st.sh PREV_SRC_DIR [OUTDIR, default results/phase5] [PAIRS, default 10]  (needs ./build)
set -u
R=$(cd "$(dirname "$0")/.." && pwd)
PREV=$1; OUT=${2:-$R/results/phase5}; PAIRS=${3:-10}
case $OUT in /*) ;; *) OUT=$R/$OUT ;; esac
mkdir -p "$OUT"
B=$(mktemp -d)
cmake -S "$PREV" -B "$B/b" -DCMAKE_BUILD_TYPE=RelWithDebInfo >/dev/null && cmake --build "$B/b" -j4 --target mini_oms >/dev/null || exit 1
RUN=$(mktemp -d); ln -s $R/data $RUN/data; mkdir $RUN/results; cd $RUN
csv=$OUT/paired_st.csv
echo "pair,build,fill_model,t2t_p50,t2t_p99,risk_p50,risk_p99,strategy_p50,wall_ms" > $csv
for i in $(seq 1 $PAIRS); do
  for b in phase4 phase5; do
    bin=$B/b/mini_oms; [ $b = phase5 ] && bin=$R/build/mini_oms
    for m in touch book; do
      s=$(date +%s%N)
      "$bin" --fill-model $m --latency > out.txt 2>/dev/null
      e=$(date +%s%N)
      awk -v i=$i -v b=$b -v m=$m -v w=$(( (e - s) / 1000000 )) '
        /^stage /{nh=NF; for(k=1;k<=NF;k++) h[$k]=k; next}
        function col(name) { return $(NF - (nh - h[name])) }
        /^tick-to-trade /{t50=col("p50"); t99=col("p99")} /^risk check /{r50=col("p50"); r99=col("p99")}
        /^strategy /{s50=col("p50")}
        END{print i","b","m","t50","t99","r50","r99","s50","w}' out.txt >> $csv
    done
  done
done
rm -rf $RUN "$B"
# medians per build and model
for m in touch book; do for b in phase4 phase5; do
  for col in 4 5 6 7 8 9; do
    v=$(awk -F, -v b=$b -v m=$m -v c=$col '$2==b && $3==m {print $c}' $csv | sort -n | awk '{a[NR]=$1} END{print a[int((NR+1)/2)]}')
    printf "%s " "$v"
  done; echo " <- median $m $b (t2t p50, t2t p99, risk p50, risk p99, strategy p50, wall ms)"
done; done
