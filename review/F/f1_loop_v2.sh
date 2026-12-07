#!/bin/bash
# F1/F2/F6 driver: repeatedly fault the leader while dtool publishes with confirms.
# Usage: f1_loop.sh <action: kill|stop|term> <iterations> <outdir>
# For stop: STOP_MIN/STOP_MAX seconds (default 1..5).
D=$(dirname $0); C=$D/cluster.sh
ACTION=$1; ITER=$2; OUT=$3; mkdir -p $OUT
NODES=${NODES:-3}
log() { echo "$(date +%s.%N | cut -c1-14) $*" | tee -a $OUT/loop.log; }
wait_leader() { # prints leader node, waits up to 60s
  for i in $(seq 1 600); do l=$($C leader); [ -n "$l" ] && { echo $l; return 0; }; sleep 0.1; done; return 1; }
isr_full() { local l=$1; [ "$($C isr $l)" = "$NODES" ]; }
wait_isr_full() { for i in $(seq 1 1200); do l=$($C leader); [ -n "$l" ] && isr_full $l && return 0; sleep 0.1; done; return 1; }
for it in $(seq 1 $ITER); do
  wait_isr_full || { log "iter $it: ISR not full after 120s"; }
  L=$(wait_leader) || { log "iter $it: no leader"; continue; }
  log "iter $it: leader=$L action=$ACTION"
  case $ACTION in
    kill) $C kill $L; sleep 0.5
          for i in $(seq 1 600); do L2=$($C leader); [ -n "$L2" ] && [ "$L2" != "$L" ] && break; sleep 0.1; done
          log "iter $it: new leader=$L2"
          sleep ${RESTART_DELAY:-1}; $C start $L ;;
    stop) s=$(( ${STOP_MIN:-1}*1000 + RANDOM % ((${STOP_MAX:-5}-${STOP_MIN:-1})*1000+1) ))
          $C stopsig $L; sleep $(echo "scale=3;$s/1000" | bc); $C cont $L
          log "iter $it: stopped ${s}ms; roles: $(for n in $(seq 1 $NODES); do echo -n "$n=$($C role $n) "; done)" ;;
    fkill) F=$(seq 1 $NODES | grep -vx $L | shuf -n1); log "iter $it: killing follower $F"
          $C kill $F; sleep ${RESTART_DELAY:-1}; $C start $F ;;
    term) $C term $L
          for i in $(seq 1 600); do $C alive $L || break; sleep 0.1; done
          L2=$(wait_leader); log "iter $it: new leader=$L2"; $C start $L ;;
  esac
  sleep ${SETTLE:-1}
done
wait_isr_full; log "done"
