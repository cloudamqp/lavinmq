#!/bin/bash
# E7c: rsync danger. A copy of follower F taken while F runs (no final rsync after F stopped),
# so it lacks messages confirmed afterwards but has F's clustering id and an up-to-date raft log.
# F is killed, then the leader is killed, then the copy starts at F's address (IP moved).
# Copy + the third node G elect a leader. If the copy wins, are confirmed messages lost?
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
RUN=${RUN:-1}; OUT=${OUT:-$S/out_e7c_${STOPF:-kill}_$RUN}; rm -rf $OUT; mkdir -p $OUT
cheal >/dev/null 2>&1; fresh3 >/dev/null || exit 1
F=$(( LEADER % 3 + 1 )); G=$(( F % 3 + 1 ))
lg_start $OUT amqp://test:test@127.0.0.$LEADER
sleep 3
rsync -a $S/d$F/ $S/d$F.new/
echo "$(ts) stale copy of follower $F taken; 3 s more confirmed load" | tee -a $S/events.log
sleep 3
lg_stop $OUT >/dev/null
sleep 1
if [ "${STOPF:-kill}" = term ]; then stopn $F; else kill9 $F; fi; sleep 0.5
kill9 $LEADER
rm -rf $S/d$F; mv $S/d$F.new $S/d$F
start $F
L=$(wait_leader $G); echo "$(ts) leader after: $L (copy is 127.0.0.$F, G is 127.0.0.$G)" | tee -a $S/events.log | tee $OUT/winner.txt
sleep 3
start $LEADER   # old leader comes back with its data
sleep 5
L2=$(wait_leader $G); L2=${L2%%:*}; L2=${L2##*.}
drain $OUT $L2 | tee $OUT/verify.txt
ctl $G cluster_status > $OUT/final_status.txt 2>&1
grep -hiE "Leader: |deleting|delete|Mismatch" $S/log$G.log | cut -c1-200 | tail -20 > $OUT/G_log.txt
cp $S/events.log $S/log*.log $OUT/
