#!/bin/bash
# Repro: a follower (B) whose raft log lags behind the ISR entries makes the cluster
# unable to elect a leader once the leader is gone, although the other follower (A)
# is in the committed ISR with all data.
#  1. ISR {L,A,B}. Cut replication (5679) L-A and L-B until the leader commits ISR {L}
#     (B's raft log gets that entry too).
#  2. Cut raft (5680) L-B only: B stops receiving raft appends, B<->A raft stays up.
#  3. Restore replication: A and B resync, leader commits ISR {L,A}, {L,A,B} with A's
#     ack. B's latest raft entry still says ISR {L}.
#  4. kill -9 L. A may campaign (in its ISR) but B refuses A (not in B's ISR {L}), and
#     B may not campaign (not in its own ISR {L}). Expected: A becomes leader within a
#     few election timeouts. Observed: no leader until L comes back.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; N=$D/net.sh; OUT=${1:-/tmp/lmqf/out/isr_deadlock}; mkdir -p $OUT
log() { echo "$(date +%T.%N | cut -c1-12) $*" | tee -a $OUT/repro.log; }
$N init; $N heal
L=$($C leader); A=$(seq 1 3 | grep -vx $L | head -1); B=$(seq 1 3 | grep -vx $L | tail -1)
log "leader=$L A=$A B=$B isr=$($C isr $L)"
DQ=deadlock RATE=200 STALL=2 /home/user/lavinmq/bin/dtool publish $OUT/pub 120 confirm amqp://t:t@127.0.0.$L > /dev/null 2>&1 & P=$!
$N cut $L $A 5679; $N cut $L $B 5679
for i in $(seq 1 300); do [ "$($C isr $L)" = 1 ] && break; sleep 0.1; done
log "step1: leader isr=$($C isr $L) (A view $($C isr $A), B view $($C isr $B))"
sleep 1
$N cut $L $B 5680
$N uncut $L $A 5679; $N uncut $L $B 5679
for i in $(seq 1 300); do [ "$($C isr $L)" = 3 ] && break; sleep 0.1; done
log "step3: leader isr=$($C isr $L) (A view $($C isr $A), B view $($C isr $B))"
sleep 1
for n in $A $B; do $C ctl $n cluster_status --format=json > $OUT/view_before_kill_n$n.json 2>&1; done
$C kill $L; kill $P 2>/dev/null
log "step4: killed leader $L"
new=
for i in $(seq 1 $((${STUCK_WAIT:-20}*10))); do for n in $A $B; do [ "$($C role $n)" = L ] && new=$n; done; [ -n "$new" ] && break; sleep 0.1; done
if [ -n "$new" ]; then log "RESULT: node $new elected after $((i/10)).$((i%10))s"; else
  log "RESULT: NO LEADER ${STUCK_WAIT:-20}s after the leader died (A=$A B=$B both up, A in committed ISR)"
  for n in $A $B; do $C ctl $n cluster_status --format=json > $OUT/view_stuck_n$n.json 2>&1; done
fi
$N heal
$C start $L
for i in $(seq 1 300); do l=$($C leader); [ -n "$l" ] && break; sleep 0.1; done
log "after restarting $L: leader=$l after $((i/10)).$((i%10))s"
