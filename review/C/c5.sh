#!/bin/bash
# C5: accidental migration: config management adds seeds (MODE=raft: seeds+password,
# MODE=seedsonly: seeds without password, MODE=raft-etcdpin: seeds+password+backend=etcd)
# to an etcd cluster, then a non leader-aware rolling restart 1,2,3 (WAIT s between nodes).
. $(dirname $0)/lib.sh
PRE=${PRE:-$BIN_NEW}; NEW=${NEW:-$BIN_NEW}; MODE=${MODE:-raft}; WAIT=${WAIT:-10}; FIRST=${FIRST:-1}
cleanup_all; etcd_start 3
for i in 1 2 3; do node_init $i; node_conf $i etcd 3; done
node_start $FIRST $PRE; wait_amqp $FIRST >/dev/null; for i in 1 2 3; do [ $i != $FIRST ] && node_start $i $PRE; done
log "etcd ISR: $(wait_etcd_isr 3) leader=n$(etcd_leader_node)"
( while true; do echo "$(ts) isr=$(ectl get lavinmq/isr --print-value-only 2>/dev/null) leader=$(etcd_leader_node)"; sleep 0.5; done ) > $C/logs/isrmon.log 2>&1 &
MON=$!
pub_start a 127.0.0.1,127.0.0.2,127.0.0.3; sleep 8
for i in 1 2 3; do
  case $MODE in
    seedsonly) node_conf $i etcd 3 "seeds = 127.0.0.1,127.0.0.2,127.0.0.3";;
    *) node_conf $i $MODE 3;;
  esac
done
for i in 1 2 3; do
  isr=$(ectl get lavinmq/isr --print-value-only); n=$(echo $isr | tr ',' '\n' | grep -c .)
  log "in-sync check before n$i: isr=$isr ($n/3) -> $([ $n = 3 ] && echo OK || echo WOULD-BLOCK)"
  node_stop $i; node_start $i $NEW; sleep $WAIT
  log "after restart n$i: alive=$(alive $i && echo y || echo n) etcd leader=n$(etcd_leader_node) isr=$(ectl get lavinmq/isr --print-value-only)"
  log "  n$i local view: $(cstatus_local $i | cut -c1-200)"
done
log "all in ISR after $(wait_all_isr 3 120)s; raft leader n$(raft_leader_node)"
sleep 3; pub_stop a; kill $MON
log "gap: $(python3 $HERE/gap.py $C/conf_a.txt)"
for i in 1 2 3; do echo "n$i: $(grep -hE "FATAL|ERROR|backend|required" $C/logs/n$i.log | sed -E 's/^[0-9T:.-]+Z +//' | sort -u | head -5 | tr '\n' '|')"; done | cut -c1-500
L=$(raft_leader_node); [ -z "$L" ] && L=$(etcd_leader_node)
log "verify: $(verify 127.0.0.$L)"
