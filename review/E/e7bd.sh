#!/bin/bash
# E7b/E7d: original node paused (SIGSTOP = partitioned, TCP stays open) while a copy of its
# data dir (same clustering id) runs at another address; then SIGCONT (partition heals).
# ROLE=follower (E7b) or leader (E7d). Two loadgens: A pinned to the original node, B via another node.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
ROLE=${ROLE:-follower}; OUT=${OUT:-$S/out_e7_${PART:-stop}_$ROLE}; rm -rf $OUT; mkdir -p $OUT/A $OUT/B
cheal >/dev/null; fresh3 || exit 1
prefill 100
if [ $ROLE = leader ]; then X=$LEADER; else X=$(( LEADER % 3 + 1 )); fi
G=$(( X % 3 + 1 )); H=$(( G % 3 + 1 ))
NODES="1 2 3 4" poller_start $OUT
QUEUE=qa lg_start $OUT/A amqp://test:test@127.0.0.$X
QUEUE=qb lg_start $OUT/B amqp://test:test@127.0.0.$G,amqp://test:test@127.0.0.$H
sleep 3
rsync -a $S/d$X/ $S/d4/
echo "$(ts) live rsync of node $X ($ROLE) taken; 3 s more load" | tee -a $S/events.log
sleep 3
if [ "${PART:-stop}" = net ]; then cpart $X; else kill -STOP $(cat $S/pid$X); echo "$(ts) SIGSTOP node $X" | tee -a $S/events.log; fi
start 4
sleep 30
ctl $G cluster_status > $OUT/status_paused.txt 2>&1
for n in $G $H 4; do echo "== node $n local view"; lctl $n cluster_status 2>&1 | head -3; done > $OUT/local_views_paused.txt
if [ "${PART:-stop}" = net ]; then cheal; else kill -CONT $(cat $S/pid$X); echo "$(ts) SIGCONT node $X" | tee -a $S/events.log; fi
sleep 20
ctl $G cluster_status > $OUT/status_resumed.txt 2>&1
for n in 1 2 3 4; do echo "== node $n local view"; lctl $n cluster_status 2>&1 | head -3; done > $OUT/local_views_resumed.txt
lg_stop $OUT/A; lg_stop $OUT/B; poller_stop $OUT
for d in A B; do grep -E "gap|error|connected|STALL|closed" $OUT/$d/loadgen.log | sed "s/^/$d /"; done | tee $OUT/gaps.txt
L=$(wait_leader $G); L=${L%%:*}; L=${L##*.}
for d in A B; do echo -n "$d: "; QUEUE=q$(echo $d | tr AB ab) drain $OUT/$d $L 2>/dev/null; done | tee $OUT/verify.txt
grep -hE "lmq.clustering.raft.*Leader: |Lost leadership|clustering id|moved|relocat|isn't a member|not a member" $S/log*.log | cut -c1-230 | sort | uniq -c | sort -k3 | head -40 > $OUT/key_logs.txt
cp $S/events.log $S/log*.log $OUT/
