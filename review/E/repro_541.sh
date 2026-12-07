#!/bin/bash
# Repro: a publishing client gets AMQP 541 INTERNAL_ERROR "Unexpected error, please report"
# when the leader loses quorum mid-publish (Coordinator::StaleLeadership raised from
# Server#update_isr via MessageStore#push, src/lavinmq/clustering/server.cr:517),
# instead of a clean connection close (320 CONNECTION_FORCED) like other step-downs.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
OUT=$S/out_repro_541; rm -rf $OUT; mkdir -p $OUT
fresh3 >/dev/null
lg_start $OUT amqp://test:test@127.0.0.$LEADER
sleep 3
for n in 1 2 3; do [ $n != $LEADER ] && kill9 $n; done
sleep 4
lg_stop $OUT >/dev/null
grep -E "error" $OUT/loadgen.log | head -3
grep -h "Unexpected error\|StaleLeadership\|INTERNAL_ERROR" $S/log$LEADER.log | head -3 | cut -c1-200
killall_nodes
