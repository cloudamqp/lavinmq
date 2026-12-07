#!/bin/bash
# C3: 3-node rolling migration: followers one at a time, leader last.
# env: PRE, KILL (""|after1|after2): kill -9 the etcd leader after 1st/2nd follower switched,
#      then start it again with the raft config after DOWN seconds (default 10)
. $(dirname $0)/lib.sh
N=3; PRE=${PRE:-$BIN_2113}; KILL=${KILL:-}; DOWN=${DOWN:-10}
cleanup_all; etcd_start 3
for i in 1 2 3; do node_init $i; node_conf $i etcd 3; done
node_start 2 $PRE; wait_amqp 2 >/dev/null; node_start 1 $PRE; node_start 3 $PRE
log "etcd ISR: $(wait_etcd_isr 3) leader=n$(etcd_leader_node)"
# monitor etcd ISR + leader every 0.5s
( while true; do echo "$(ts) isr=$(ectl get lavinmq/isr --print-value-only 2>/dev/null) leader=$(etcd_leader_node)"; sleep 0.5; done ) > $C/logs/isrmon.log 2>&1 &
MON=$!
pub_start a 127.0.0.1,127.0.0.2,127.0.0.3; sleep 8
L=$(etcd_leader_node); FS=$(for i in 1 2 3; do [ $i != $L ] && echo $i; done)
k=0
for f in $FS; do
  k=$((k+1)); node_stop $f; node_conf $f raft 3; node_start $f
  log "switched follower n$f to raft; etcd isr=$(ectl get lavinmq/isr --print-value-only) leader=n$(etcd_leader_node)"
  sleep 8
  if [ "$KILL" = "after$k" ]; then
    L2=$(etcd_leader_node); log "KILL -9 etcd leader n$L2"; node_kill $L2; TK=$(ts)
    sleep 15; log "15s after kill: etcd leader=n$(etcd_leader_node) isr=$(ectl get lavinmq/isr --print-value-only)"
    log "n$f view: $(cstatus_local $f | cut -c1-300)"
    sleep $((DOWN>15 ? DOWN-15 : 0))
    if [ "$k" = 1 ]; then
      # etcd failed over to the other etcd follower; continue the procedure with it as leader
      node_conf $L2 raft 3; node_start $L2; log "restarted killed n$L2 with raft config"
      L=$(etcd_leader_node); log "new etcd leader n$L"
      continue
    else
      node_conf $L2 raft 3; node_start $L2; log "restarted killed n$L2 with raft config"; L=done; break
    fi
  fi
done
if [ "$L" != done ]; then
  L=$(etcd_leader_node); for f in 1 2 3; do alive $f || true; done
  log "switching leader n$L last"; node_stop $L; node_conf $L raft 3; node_start $L
fi
log "all in ISR after $(wait_all_isr 3 300)s; raft leader n$(raft_leader_node)"
sleep 5; pub_stop a; kill $MON
log "gap: $(python3 $HERE/gap.py $C/conf_a.txt)"
# no-redundancy window: time etcd ISR had 1 id while an etcd leader existed
python3 - $C/logs/isrmon.log <<'P' | tee -a $C/logs/run.log
import sys
rows=[l.split() for l in open(sys.argv[1]) if 'isr=' in l]
one=[float(r[0]) for r in rows if len(r)>1 and r[1]!='isr=' and len(r[1][4:].split(','))==1]
print(f"etcd ISR size==1 for ~{len(one)*0.5:.1f}s of {len(rows)*0.5:.1f}s monitored" + (f" (from {one[0]:.1f} to {one[-1]:.1f})" if one else ""))
P
sync_summary 3 | sed -E 's/INFO lmq.clustering.(raft|client|runner) //g' | cut -c1-400
log "verify: $(verify 127.0.0.$(raft_leader_node))"
