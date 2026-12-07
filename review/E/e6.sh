#!/bin/bash
# E6: forced replacement of a dead node (kill -9, data dir wiped). ROLE=follower|leader.
# New node at a new address (127.0.0.4): remove dead id + add new.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
ROLE=${ROLE:-follower}; OUT=${OUT:-$S/out_e6_$ROLE}; rm -rf $OUT; mkdir -p $OUT
fresh3 || exit 1
prefill ${PREFILL_MB:-300}
if [ $ROLE = leader ]; then X=$LEADER; else X=$(( LEADER % 3 + 1 )); fi
OTHER=$(( X % 3 + 1 )); THIRD=$(( OTHER % 3 + 1 ))
DEADID=$(api $LEADER /api/cluster | python3 -c "import json,sys;print([m['node_id'] for m in json.load(sys.stdin)['members'] if m['address'].startswith('127.0.0.$X:')][0])")
NODES="1 2 3 4" poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.$LEADER,amqp://test:test@127.0.0.$OTHER,amqp://test:test@127.0.0.$THIRD
sleep 5
t0=$(date +%s.%N)
kill9 $X; rm -rf $S/d$X
echo "$(ts) node $X ($ROLE, id $DEADID) killed and wiped" | tee -a $S/events.log
L=$(wait_leader $OTHER); echo "$(ts) leader: $L" | tee -a $S/events.log
t1=$(date +%s.%N)
sleep 2
for i in $(seq 1 50); do ctl $OTHER remove_cluster_member $DEADID 2>&1 | tee -a $OUT/ctl.log | grep -qiE "pending|error|not |conflict|unavail" || break; sleep 0.2; done
echo "$(ts) removed dead id $DEADID" | tee -a $S/events.log
start 4
sleep 1
for i in $(seq 1 50); do ctl $OTHER add_cluster_member 127.0.0.4:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "error|couldn|pending|conflict" || break; sleep 0.2; done
wait_isr $OTHER 127.0.0.4 && echo "$(ts) node 4 in ISR" | tee -a $S/events.log
for i in $(seq 1 100); do ctl $OTHER promote_cluster_member 127.0.0.4:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "caught|pending|error|not " || break; sleep 0.2; done
echo "$(ts) promoted" | tee -a $S/events.log
t2=$(date +%s.%N)
sleep 5
lg_stop $OUT; poller_stop $OUT
ctl $OTHER cluster_status | tee $OUT/final_status.txt
python3 -c "print('kill->leader %.2fs, kill->3 voters again %.2fs'%($t1-$t0,$t2-$t0))" | tee $OUT/timing.txt
grep -E "gap|error|connected|STALL|closed" $OUT/loadgen.log | tee $OUT/gaps.txt
drain $OUT 4 | tee $OUT/verify.txt
cp $S/events.log $S/log*.log $OUT/
