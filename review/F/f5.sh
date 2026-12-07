#!/bin/bash
# f5.sh <outdir> <delays_ms...>: for each .raft_state fsync delay on ALL nodes, run a follower
# kill loop and a leader kill loop under confirm load; record leader changes and save durations.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; OUT=$1; shift; mkdir -p $OUT
ITER=${ITER:-8}
for d in "$@"; do
  for n in 1 2 3; do echo $d > /tmp/lmqf-tools/fsync_n$n; done
  for a in fkill kill; do
    name=f5_${d}ms_$a
    $D/watch_leader.sh /tmp/lmqf/out/$name.leaders & W=$!
    ./scenario.sh $name confirm $((ITER * 6 + 10)) $D/f1_loop.sh $a $ITER > /dev/null 2>&1
    kill $W
    s=/tmp/lmqf/out/$name/summary
    {
      echo "== delay=${d}ms action=$a"
      grep -E '^published|^confirmed|gaps' $s
      echo "leader/term transitions: $(awk '{print $2"@"$3}' /tmp/lmqf/out/$name.leaders | tr '\n' ' ')"
      for n in 1 2 3; do echo "n$n save_sum=$($C metric $n lavinmq_raft_storage_save_duration_seconds_sum) save_count=$($C metric $n lavinmq_raft_storage_save_duration_seconds_count)"; done
      grep -c 'ISR not full\|no leader' /tmp/lmqf/out/$name/loop.log | sed 's/^/loop problems: /'
    } | tee -a $OUT/f5.summary
  done
done
for n in 1 2 3; do echo 0 > /tmp/lmqf-tools/fsync_n$n; done
