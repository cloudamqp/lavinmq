#!/bin/bash
# C7b-2: raft -> etcd (backend=etcd, .raft_state kept, otherwise per docs) -> raft again.
# n3 is down during the etcd period and misses confirmed data; its stale raft log still lists it in the ISR.
. $(dirname $0)/lib.sh
cleanup_all; etcd_start 3
for i in 1 2 3; do node_init $i; node_conf $i raft 3; done
for i in 1 2 3; do node_start $i; done
log "raft fresh: $(wait_all_isr 3 60)s leader n$(raft_leader_node)"
RL=$(raft_leader_node)
pub_start a 127.0.0.$RL "--count 3000"; sleep 4
for i in 1 2 3; do [ $i != $RL ] && node_stop $i; done; node_stop $RL
# to etcd, per docs except .raft_state kept
etcdctl --endpoints=127.0.0.1:2379 del lavinmq/isr >/dev/null
for i in 1 2 3; do node_conf $i raft-etcdpin 3; done
node_start 1; wait_amqp 1 >/dev/null; node_start 2; node_start 3
log "etcd: ISR $(wait_etcd_isr 3) leader n$(etcd_leader_node)"
EL=$(etcd_leader_node); [ $EL = 3 ] && { log "n3 leads on etcd, rerun"; exit 1; }
node_stop 3; log "n3 stopped"
pub_start b 127.0.0.$EL "--start 1000000 --count 4000"; sleep 6; pub_stop b
log "confirmed a=$(wc -l <$C/conf_a.txt) b=$(wc -l <$C/conf_b.txt); etcd ISR $(ectl get lavinmq/isr --print-value-only)"
for i in 1 2; do [ $i != $EL ] && node_stop $i; done; node_stop $EL
# back to raft: n3 starts first
for i in 3 1 2; do node_conf $i raft 3; node_start $i; sleep 0.3; done
log "raft again: $(wait_all_isr 3 60)s leader n$(raft_leader_node)"
for i in 1 2 3; do echo "n$i: $(awk '/^=== start/{b=""} {b=b"\n"$0} END{print b}' $C/logs/n$i.log | grep -E "Deleting|Compared [0-9]+ files|Leader:" | sed -E 's/^[0-9T:.-]+Z +//' | uniq | head -4 | tr '\n' '|')"; done | cut -c1-500
log "verify: $(verify 127.0.0.$(raft_leader_node))"
