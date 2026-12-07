#!/bin/bash
# C2/C4: N-node etcd cluster -> raft, stop-all procedure.
# env: N (3), PRE (pre-migration bin), ORDER (start order, e.g. "3 2 1"), SLOW ("node:delay_s")
. $(dirname $0)/lib.sh
N=${N:-3}; PRE=${PRE:-$BIN_NEW}; ORDER=${ORDER:-$(seq -s' ' 1 $N)}; SLOW=${SLOW:-}
HOSTS=$(seq -s, -f "127.0.0.%g" 1 $N)
cleanup_all
etcd_start $N
for i in $(seq 1 $N); do node_init $i; node_conf $i etcd $N; done
FIRST=${FIRST:-1}
node_start $FIRST $PRE; wait_amqp $FIRST >/dev/null
for i in $(seq 1 $N); do [ $i != $FIRST ] && node_start $i $PRE; done
log "etcd ISR: $(wait_etcd_isr $N) leader=n$(etcd_leader_node)"
[ -n "$BACKLOG" ] && python3 $HERE/pub.py --hosts 127.0.0.$FIRST --out $C/conf_bl.txt --count $BACKLOG --size 10000 --start 90000000 2>/dev/null
pub_start a $HOSTS; sleep 10
[ -n "$NOLOAD_AT_STOP" ] && { pub_stop a; sleep 2; }
L=$(etcd_leader_node); log "stopping followers then leader n$L"
if [ -n "$STOPORDER" ]; then
  for i in $STOPORDER; do node_stop $i; log "stopped n$i, etcd leader now n$(etcd_leader_node) isr=$(ectl get lavinmq/isr --print-value-only)"; sleep 1; done; T0=$(ts)
else
  for i in $(seq 1 $N); do [ $i != $L ] && node_stop $i; done
  sleep 1; node_stop $L; T0=$(ts)
fi
log "etcd ISR after stop: $(ectl get lavinmq/isr --print-value-only)"
for i in $(seq 1 $N); do node_conf $i raft $N; done
for i in $ORDER; do
  if [ -n "$SLOW" ] && [ "${SLOW%%:*}" = "$i" ]; then
    (sleep ${SLOW##*:}; node_start $i; log "slow node n$i started") & continue
  fi
  node_start $i
done
W=$(wait_all_isr $N 600); log "all $N in ISR $(echo "$(ts)-$T0"|bc)s after leader stop"
[ -n "$NOLOAD_AT_STOP" ] && pub_start b $HOSTS "--start 10000000 --count 2000"
log "raft leader: n$(raft_leader_node $N)"
sleep 5; pub_stop a; pub_stop b 2>/dev/null
log "status: $(cstatus 1)"
log "gap: $(python3 $HERE/gap.py $C/conf_a.txt)"
sync_summary $N | tee -a $C/logs/run.log
log "verify: $(verify 127.0.0.1 2>/dev/null)"
grep -hE "ERROR|FATAL|WARN" $C/logs/n*.log | grep -v "mmap\|max_map\|limits should" | sed -E 's/^[0-9T:.-]+Z +//' | sort | uniq -c | sort -rn | head -20
