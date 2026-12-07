#!/bin/bash
# f5d_bulksync.sh <iters> <outdir>: with a large backlog on the leader, a follower is stopped, its
# broker data removed (keeping .raft_state, so same member), and restarted: it full-syncs the
# backlog, writing GBs to the shared filesystem. Logs leader changes per iteration.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; ITER=$1; OUT=$2; ROOT=/tmp/lmqf
log() { echo "$(date +%s.%N | cut -c1-14) $*" | tee -a $OUT/loop.log; }
wait_isr_full() { for i in $(seq 1 3000); do l=$($C leader); [ -n "$l" ] && [ "$($C isr $l)" = 3 ] && return 0; sleep 0.1; done; return 1; }
for it in $(seq 1 $ITER); do
  wait_isr_full || log "iter $it: ISR not full after 300s"
  L=$($C leader); F=$(seq 1 3 | grep -vx $L | shuf -n1); t0=$($C metric $L lavinmq_raft_term)
  log "iter $it: leader=$L term=$t0, wiping broker data of follower $F"
  $C term $F; for i in $(seq 1 300); do $C alive $F || break; sleep 0.1; done
  find $ROOT/n$F/data -mindepth 1 -maxdepth 1 ! -name .raft_state -exec rm -rf {} +
  $C start $F; s=$(date +%s)
  wait_isr_full; t1=$(for n in 1 2 3; do $C metric $n lavinmq_raft_term; done | sort -n | tail -1)
  log "iter $it: follower $F back in ISR after $(( $(date +%s) - s ))s; leader=$($C leader); elections during sync: $((t1 - t0))"
  sleep 3
done
