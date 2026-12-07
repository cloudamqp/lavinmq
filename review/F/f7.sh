#!/bin/bash
# f7.sh <outdir>: 5-node raft. Kill -9 the leader and one follower (3 of 5 left: must stay
# available), then a 3rd node (2 of 5: must be unavailable), then restart one (3 of 5: available
# again), then the rest. Confirm-tracking load throughout.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; export NODES=5; OUT=$1
log() { echo "$(date +%s.%N | cut -c1-14) $*" | tee -a $OUT/loop.log; }
roles() { for n in 1 2 3 4 5; do echo -n "$n=$($C role $n)/isr$($C isr $n) "; done; }
wait_leader() { for i in $(seq 1 ${2:-300}); do l=$($C leader); [ -n "$l" ] && [ "$l" != "$1" ] && { echo $l; return 0; }; sleep 0.1; done; return 1; }
wait_isr() { for i in $(seq 1 600); do l=$($C leader); [ -n "$l" ] && [ "$($C isr $l)" = "$1" ] && return 0; sleep 0.1; done; return 1; }
wait_isr 5; L=$($C leader); F=$(seq 1 5 | grep -vx $L | head -1)
log "start: leader=$L $(roles)"
$C kill $L; $C kill $F; log "killed leader $L and follower $F"
L2=$(wait_leader $L) && log "3/5 up: new leader $L2 after kill" || log "3/5 up: NO LEADER in 30s"
wait_isr 3 && log "ISR=3 on leader $L2"; sleep 5; log "3/5 steady: $(roles)"
K=$(seq 1 5 | grep -vx "$L" | grep -vx "$F" | grep -vx "$L2" | head -1)
log "killing 3rd node $K (a follower), leaving 2 of 5"
$C kill $K; sleep 10
log "2/5 after 10s: leader=$($C leader) $(roles)"
$C kill $L2 2>/dev/null; log "also killed leader $L2 -> 1/5 up"; sleep 3
log "restarting $K and $L2 (3/5)"; $C start $K; $C start $L2
L3=$(wait_leader none 600) && log "3/5 again: leader $L3" || log "3/5 again: NO LEADER in 60s"
log "restarting $L and $F (5/5)"; $C start $L; $C start $F
wait_isr 5 && log "ISR=5: $(roles)" || log "ISR not 5 after 60s: $(roles)"
