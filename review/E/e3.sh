#!/bin/bash
# E3: raft-native replacement of node X (ROLE=follower|leader) by new node 4 at a new address
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
ROLE=${ROLE:-follower}; OUT=${OUT:-$S/out_e3}; MB=${PREFILL_MB:-1024}
rm -rf $OUT; mkdir -p $OUT
fresh3 || exit 1
prefill $MB
du -sh $S/d$LEADER | tee $OUT/size.txt
if [ $ROLE = leader ]; then X=$LEADER; else X=$(( LEADER % 3 + 1 )); fi
OTHER=$(( X % 3 + 1 ))
echo "$(ts) replace node $X ($ROLE) by 4, leader $LEADER" | tee -a $S/events.log
NODES="1 2 3 4" poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.$LEADER,amqp://test:test@127.0.0.$OTHER
sleep 5
# CPU sampler for the leader during sync
( while true; do echo "$(ts) $(ps -o %cpu=,rss= -p $(cat $S/pid$LEADER))"; sleep 1; done ) > $OUT/leader_cpu.log 2>&1 & CPUPID=$!
metrics_snap() { for n in 1 2 3 4; do echo "== node $n $1"; curl -s http://127.0.0.$n:15692/metrics | grep -E "raft_storage_save_duration_seconds_(bucket|sum|count)" | grep -vE "le=\"0\.0"; done >> $OUT/raft_save_metrics.txt; }
metrics_snap before
if [ -n "$PRESEED" ]; then rsync -a $S/d$X/ $S/d4/; rm -f $S/d4/.raft_state; echo "$(ts) preseeded d4 from live rsync of node $X, .raft_state deleted" | tee -a $S/events.log; fi
t0=$(date +%s.%N)
start 4
sleep 1
for i in $(seq 1 50); do ctl $OTHER add_cluster_member 127.0.0.4 && break; sleep 0.2; done 2>&1 | tee -a $OUT/ctl.log
t1=$(date +%s.%N)
wait_isr $OTHER 127.0.0.4 6000 && echo "$(ts) node 4 in ISR" | tee -a $S/events.log
t2=$(date +%s.%N)
kill $CPUPID
for i in $(seq 1 100); do ctl $OTHER promote_cluster_member 127.0.0.4:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "caught|pending|error|not " || break; sleep 0.2; done
t3=$(date +%s.%N)
metrics_snap after_sync_promote
if [ $ROLE = leader ]; then
  echo "$(ts) transfer" | tee -a $S/events.log
  ctl $OTHER transfer_leadership --target 127.0.0.4:5680 --wait 2>&1 | tee -a $OUT/ctl.log
  echo "$(ts) transferred" | tee -a $S/events.log
fi
t4=$(date +%s.%N)
for i in $(seq 1 50); do ctl $OTHER remove_cluster_member 127.0.0.$X:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "pending|error|not " || break; sleep 0.2; done
echo "$(ts) removed $X" | tee -a $S/events.log
sleep 2
stopn $X
t5=$(date +%s.%N)
sleep 10
lg_stop $OUT
poller_stop $OUT
status $OTHER > $OUT/final_status.json
python3 -c "print('add=%.2fs sync(add->in_isr)=%.2fs promote=%.2fs transfer=%.2fs remove+stop=%.2fs total=%.2fs'%($t1-$t0,$t2-$t1,$t3-$t2,$t4-$t3,$t5-$t4,$t5-$t0))" | tee $OUT/timing.txt
grep -E "gap|error|connected" $OUT/loadgen.log | tee $OUT/gaps.txt
drain $OUT 4 | tee $OUT/verify.txt
cp $S/events.log $S/log*.log $OUT/
