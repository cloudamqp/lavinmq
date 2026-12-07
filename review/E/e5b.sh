#!/bin/bash
# E5b: quorum exposure of the 2-voter window when replacing a single node.
# Kill -9 node 2 (a) while it's a learner, (b) after promote (2 voters), and measure the outage.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
OUT=${OUT:-$S/out_e5b}; rm -rf $OUT; mkdir -p $OUT
killall_nodes; rm -rf $S/d1 $S/d2 $S/d3 $S/d4 $S/log*.log $S/events.log
SEEDS=127.0.0.1 start 1
wait_leader 1 >/dev/null; LEADER=1; mkuser 1
prefill 100
NODES="1 2" poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.1
sleep 3
SEEDS=127.0.0.1 start 2; sleep 1
ctl 1 add_cluster_member 127.0.0.2:5680; echo
wait_isr 1 127.0.0.2 && echo "$(ts) node 2 learner in ISR" | tee -a $S/events.log
sleep 2
kill9 2
sleep 5
echo "$(ts) (a) learner killed, restart it" | tee -a $S/events.log
SEEDS=127.0.0.1 start 2
wait_isr 1 127.0.0.2 && echo "$(ts) node 2 learner back in ISR" | tee -a $S/events.log
for i in $(seq 1 100); do ctl 1 promote_cluster_member 127.0.0.2:5680 2>&1 | grep -qiE "caught|pending|error|not " || break; sleep 0.2; done
echo "$(ts) promoted, 2 voters" | tee -a $S/events.log
sleep 3
kill9 2
sleep 10
echo "$(ts) (b) voter killed 10s ago, restart it" | tee -a $S/events.log
lctl 1 cluster_status > $OUT/node1_view_while_2_down.txt 2>&1
SEEDS=127.0.0.1 start 2
wait_leader 1 >/dev/null && echo "$(ts) leader again: $(wait_leader 1)" | tee -a $S/events.log
sleep 5
lg_stop $OUT; poller_stop $OUT
grep -E "gap|error|connected|STALL|closed" $OUT/loadgen.log | tee $OUT/gaps.txt
L=$(wait_leader 1); L=${L%%:*}; L=${L##*.}
drain $OUT $L | tee $OUT/verify.txt
cp $S/events.log $S/log*.log $OUT/
