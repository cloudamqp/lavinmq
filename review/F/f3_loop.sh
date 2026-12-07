#!/bin/bash
# f3_loop.sh transfer <iters> <outdir> : lavinmqctl transfer_leadership --wait on the leader
# f3_loop.sh rolling <iters> <outdir>  : graceful (SIGTERM) restart of nodes 1,2,3 in order,
#                                         waiting for ISR=3 before each, like CloudAMQP
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; NODES=${NODES:-3}
ACTION=$1; ITER=$2; OUT=$3
log() { echo "$(date +%s.%N | cut -c1-14) $*" | tee -a $OUT/loop.log; }
wait_isr_full() { for i in $(seq 1 1200); do l=$($C leader); [ -n "$l" ] && [ "$($C isr $l)" = "$NODES" ] && return 0; sleep 0.1; done; return 1; }
$D/watch_leader.sh $OUT/leaders.log & W=$!
for it in $(seq 1 $ITER); do
  case $ACTION in
  transfer)
    wait_isr_full || log "iter $it: ISR not full"
    L=$($C leader); t0=$(date +%s.%N)
    r=$($C ctl $L transfer_leadership --wait 2>&1 | tr '\n' ' ')
    log "iter $it: leader=$L -> $($C leader) took $(echo "$(date +%s.%N) - $t0" | bc | cut -c1-6)s: $r"
    sleep 1 ;;
  rolling)
    lines0=$(wc -l < $OUT/leaders.log)
    for n in $(seq 1 $NODES); do
      wait_isr_full || log "iter $it: ISR not full before node $n"
      log "iter $it: restarting node $n (leader=$($C leader))"
      $C term $n; for i in $(seq 1 900); do $C alive $n || break; sleep 0.1; done
      $C alive $n && log "iter $it: node $n didn't stop in 90s"
      $C start $n
    done
    wait_isr_full; sleep 0.5
    log "iter $it: rolling restart done, leader-log lines added: $(( $(wc -l < $OUT/leaders.log) - lines0 ))" ;;
  esac
done
kill $W
