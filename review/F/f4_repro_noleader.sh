#!/bin/bash
# Repro: right after the ISR becomes full, drop the leader's outgoing packets to both
# followers (5679,5680). The two followers can talk to each other and should elect one of
# them within a few election timeouts. Reports iterations where none is elected within
# WAIT seconds, with every node's own view (cluster_status over its control socket).
# Usage: f4_repro_noleader.sh <iters> <outdir>
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; N=$D/net.sh; ITER=$1; OUT=$2; WAIT=${WAIT:-8}
mkdir -p $OUT; $N init; fails=0
wait_isr_full() { for i in $(seq 1 1200); do l=$($C leader); [ -n "$l" ] && [ "$($C isr $l)" = 3 ] && return 0; sleep 0.05; done; return 1; }
for it in $(seq 1 $ITER); do
  wait_isr_full || { echo "iter $it: ISR not full"; continue; }
  L=$($C leader); F=$(seq 1 3 | grep -vx $L)
  [ -n "$PRE_DELAY" ] && sleep $PRE_DELAY
  for f in $F; do $N oneway $L $f 5679,5680; done
  t0=$(date +%s.%N); new=
  while [ $(echo "$(date +%s.%N) - $t0 < $WAIT" | bc) = 1 ]; do
    for f in $F; do [ "$($C role $f)" = L ] && new=$f; done
    [ -n "$new" ] && break; sleep 0.1
  done
  if [ -n "$new" ]; then
    echo "iter $it: leader $L -> $new after $(echo "$(date +%s.%N) - $t0" | bc | cut -c1-5)s" | tee -a $OUT/repro.log
  else
    fails=$((fails+1))
    echo "iter $it: NO LEADER among $(echo $F) for ${WAIT}s (old leader $L)" | tee -a $OUT/repro.log
    for n in 1 2 3; do echo "-- n$n view:"; $C ctl $n cluster_status --format=json 2>&1; done > $OUT/fail$it.views
    for n in 1 2 3; do echo "-- n$n"; tail -40 /tmp/lmqf/n$n/log; done > $OUT/fail$it.logs
  fi
  $N heal; sleep 1
done
echo "failures: $fails/$ITER" | tee -a $OUT/repro.log
