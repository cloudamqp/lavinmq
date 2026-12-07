#!/bin/bash
# f4_loop.sh <mode> <iters> <outdir>; HOLD seconds (default 10) per fault.
# modes: raft_iso   leader cut from both followers on 5680
#        repl_iso   leader cut from both followers on 5679
#        full_iso   leader cut from both followers on 5679,5680
#        oneway     leader's packets to both followers dropped on 5680,5679 (followers->leader delivered)
#        oneway_in  followers' packets to the leader dropped (leader->followers delivered)
#        partial    one follower cut from the leader only (both ports); the other follower sees both
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; N=$D/net.sh; NODES=${NODES:-3}
MODE=$1; ITER=$2; OUT=$3; HOLD=${HOLD:-10}
log() { echo "$(date +%s.%N | cut -c1-14) $*" | tee -a $OUT/loop.log; }
roles() { for n in $(seq 1 $NODES); do echo -n "$n=$($C role $n)/isr$($C metric $n lavinmq_raft_isr_size) "; done; }
wait_isr_full() { for i in $(seq 1 1200); do l=$($C leader); [ -n "$l" ] && [ "$($C isr $l)" = "$NODES" ] && return 0; sleep 0.1; done; return 1; }
$N init
$D/watch_leader.sh $OUT/leaders.log & W=$!
for it in $(seq 1 $ITER); do
  wait_isr_full || log "iter $it: ISR not full after 120s: $(roles)"
  L=$($C leader); F=$(seq 1 $NODES | grep -vx $L | tr '\n' ' '); F1=${F%% *}
  log "iter $it: leader=$L mode=$MODE"
  case $MODE in
    raft_iso) for f in $F; do $N cut $L $f 5680; done ;;
    repl_iso) for f in $F; do $N cut $L $f 5679; done ;;
    full_iso) for f in $F; do $N cut $L $f 5679,5680; done ;;
    oneway) for f in $F; do $N oneway $L $f 5679,5680; done ;;
    oneway_in) for f in $F; do $N oneway $f $L 5679,5680; done ;;
    partial) $N cut $L $F1 5679,5680 ;;
  esac
  for s in $(seq 1 $HOLD); do sleep 1; [ $s = 3 -o $s = $HOLD ] && log "iter $it: t+${s}s $(roles)"; done
  $N heal
  log "iter $it: healed"
  sleep 2
done
wait_isr_full; log "done $(roles)"
kill $W
