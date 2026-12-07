#!/bin/bash
# C1: 1-node etcd cluster -> raft (seeds = itself + password)
# usage: c1.sh [pre-migration-binary]
. $(dirname $0)/lib.sh
PRE=${1:-$BIN_NEW}
cleanup_all
etcd_start 1
node_init 1; node_conf 1 etcd 1; node_start 1 $PRE
log "C1 etcd start: $(wait_amqp 1)s"
pub_start a 127.0.0.1; sleep 8
log "etcd isr=$(ectl get lavinmq/isr --print-value-only) leader=$(etcd_leader)"
node_stop 1; T0=$(ts)
node_conf 1 raft 1
node_start 1
log "C1 raft up after $(wait_amqp 1)s (restart window incl stop: $(echo "$(ts)-$T0"|bc)s)"
sleep 5
log "status: $(cstatus 1)"
# etcd no longer needed
etcd_member_stop 1; node_stop 1
node_conf 1 raft 1 "" ; sed -i '/etcd_endpoints/d' $C/n1.ini
node_start 1; log "C1 restart without etcd: $(wait_amqp 1)s"
sleep 3; pub_stop a
log "gap: $(python3 $HERE/gap.py $C/conf_a.txt)"
log "verify: $(verify 127.0.0.1)"
grep -iE "error|fatal|warn" $C/logs/n1.log | grep -v "pika" | sort | uniq -c | sort -rn | head -20
