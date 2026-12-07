#!/bin/bash
# E8: leader stall while a new node full-syncs, vs data size and file count.
# Single-node raft (node 1, the "big single-node plan") + node 2 added as learner.
# MB = data in one queue; QUEUES = extra queues with MSGS small messages each (many files).
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
MB=${MB:-1024}; QUEUES=${QUEUES:-0}; MSGS=${MSGS:-10}
OUT=${OUT:-$S/out_e8_${MB}mb_${QUEUES}q}; rm -rf $OUT; mkdir -p $OUT
killall_nodes; rm -rf $S/d1 $S/d2 $S/log*.log $S/events.log
SEEDS=127.0.0.1 start 1; wait_leader 1 >/dev/null; LEADER=1; mkuser 1
[ $MB -gt 0 ] && prefill $MB
if [ $QUEUES -gt 0 ]; then
  $ROOT/bin/lavinmqperf throughput --uri=amqp://test:test@127.0.0.1 -x 1 -y 0 -s 256 -C $((QUEUES*MSGS)) -p -c 1000 -q -j \
    --queue-pattern="mq-%" --queue-pattern-from=1 --queue-pattern-to=$QUEUES > /dev/null 2>&1
fi
echo "$(ts) data: $(du -sh $S/d1 | cut -f1), files: $(find $S/d1 -type f | wc -l)" | tee -a $S/events.log | tee $OUT/size.txt
NODES="1 2" poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.1
sleep 5
SEEDS=127.0.0.1 start 2; sleep 1
ctl 1 add_cluster_member 127.0.0.2:5680 >/dev/null
t0=$(date +%s.%N)
wait_isr 1 127.0.0.2 9000 && echo "$(ts) node 2 in ISR" | tee -a $S/events.log
t1=$(date +%s.%N)
sleep 5
lg_stop $OUT >/dev/null; poller_stop $OUT
python3 -c "print('add->in_isr %.1fs'%($t1-$t0))" | tee $OUT/timing.txt
grep -E "gap|error|STALL" $OUT/loadgen.log | grep -v STALL | tee $OUT/gaps.txt
grep -hE "Accepted ID|Calculating hashes|File list sent|files requested|Uploaded all|In-sync|Lost leadership|No leader" $S/log1.log | cut -c12-23,25- | cut -c1-140 | tee $OUT/phases.txt
grep -c "TimeoutError" $OUT/status.log | sed 's/^/http_timeouts_on_poller=/' | tee -a $OUT/gaps.txt
drain $OUT 1 | tee $OUT/verify.txt
killall_nodes; rm -rf $S/d1 $S/d2
