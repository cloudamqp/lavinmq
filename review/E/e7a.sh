#!/bin/bash
# E7a: copy of a running follower's data dir started at another address while the original runs.
# E7b: original follower partitioned from the others, copy started at another address, then heal.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
OUT=${OUT:-$S/out_e7ab}; rm -rf $OUT; mkdir -p $OUT; heal >/dev/null
fresh3 || exit 1
prefill 100
F=$(( LEADER % 3 + 1 )); G=$(( F % 3 + 1 ))
NODES="1 2 3 4" poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.$LEADER,amqp://test:test@127.0.0.$G
sleep 3
rsync -a $S/d$F/ $S/d4/
echo "$(ts) E7a: copy of follower $F (live rsync) started at 127.0.0.4 while original runs" | tee -a $S/events.log
start 4
sleep 15
ctl $LEADER cluster_status > $OUT/status_e7a.txt 2>&1
grep -hiE "clustering id|conflict|same id|IdConnected|moved|relocat|learner" $S/log*.log | grep -v "No raft state" | cut -c1-260 > $OUT/e7a_logs.txt
echo "$(ts) E7b: stop copy, partition original follower $F from the others, start copy again at 127.0.0.4" | tee -a $S/events.log
stopn 4
partition $F $LEADER; partition $F $G
sleep 3
start 4
sleep 25
ctl $LEADER cluster_status > $OUT/status_e7b_partitioned.txt 2>&1
for n in 1 2 3 4; do echo "== node $n local view"; lctl $n cluster_status 2>&1 | head -3; done > $OUT/local_views_partitioned.txt
heal
sleep 20
ctl $LEADER cluster_status > $OUT/status_e7b_healed.txt 2>&1
for n in 1 2 3 4; do echo "== node $n local view"; lctl $n cluster_status 2>&1 | head -3; done > $OUT/local_views_healed.txt
lg_stop $OUT; poller_stop $OUT
grep -E "gap|error|connected|STALL|closed" $OUT/loadgen.log | tee $OUT/gaps.txt
drain $OUT $LEADER | tee $OUT/verify.txt
grep -hE "Leader: |Lost leadership" $S/log*.log | cut -c1-140 > $OUT/leader_events.txt
cp $S/events.log $S/log*.log $OUT/
