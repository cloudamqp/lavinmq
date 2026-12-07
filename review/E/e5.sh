#!/bin/bash
# E5: single-node raft cluster (node 1) replaced raft-native by node 2.
# Clients only know node 1 (like DNS pointing at the old VM until it's moved).
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
OUT=${OUT:-$S/out_e5}; rm -rf $OUT; mkdir -p $OUT
killall_nodes; rm -rf $S/d1 $S/d2 $S/d3 $S/d4 $S/log*.log $S/events.log
SEEDS=127.0.0.1 start 1
wait_leader 1 >/dev/null; LEADER=1; mkuser 1
prefill ${PREFILL_MB:-300}
NODES="1 2" poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.1
sleep 5
t0=$(date +%s.%N)
SEEDS=127.0.0.1 start 2; sleep 1
for i in $(seq 1 50); do ctl 1 add_cluster_member 127.0.0.2:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "error|couldn" || break; sleep 0.2; done; echo
wait_isr 1 127.0.0.2 && echo "$(ts) node 2 in ISR" | tee -a $S/events.log
t1=$(date +%s.%N)
for i in $(seq 1 100); do ctl 1 promote_cluster_member 127.0.0.2:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "caught|pending|error|not " || break; sleep 0.2; done
echo "$(ts) promoted: 2 voters, quorum 2" | tee -a $S/events.log
t2=$(date +%s.%N)
ctl 1 transfer_leadership --target 127.0.0.2:5680 --wait 2>&1 | tee -a $OUT/ctl.log
echo "$(ts) transferred" | tee -a $S/events.log
t3=$(date +%s.%N)
sleep 3
for i in $(seq 1 50); do ctl 2 remove_cluster_member 127.0.0.1:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "pending|error|not " || break; sleep 0.2; done
echo "$(ts) removed node 1 (still running)" | tee -a $S/events.log
t4=$(date +%s.%N)
# Does the removed node 1 still forward clients?
for w in 3 65; do
  sleep $w
  echo "$(ts) probe new connection via removed node 1 after +${w}s" | tee -a $OUT/probe.log
  timeout 10 $ROOT/bin/lavinmqperf throughput --uri=amqp://test:test@127.0.0.1 -x 1 -y 0 -C 10 -u probe -c 10 -q -j >> $OUT/probe.log 2>&1; echo "exit=$?" >> $OUT/probe.log
  tail -3 $OUT/loadgen.log >> $OUT/probe.log
done
lctl 1 cluster_status > $OUT/node1_local_status.txt 2>&1
stopn 1
sleep 5
lg_stop $OUT; poller_stop $OUT
python3 -c "print('add+sync=%.2fs promote=%.2fs (2-voter window promote->remove %.2fs) transfer=%.2fs'%($t1-$t0,$t2-$t1,$t4-$t1,$t3-$t2))" | tee $OUT/timing.txt
grep -E "gap|error|connected|STALL" $OUT/loadgen.log | tee $OUT/gaps.txt
drain $OUT 2 | tee $OUT/verify.txt
cp $S/events.log $S/log*.log $OUT/
