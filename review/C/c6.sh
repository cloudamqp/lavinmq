#!/bin/bash
# C6: etcd ISR edge cases at migration. CASE=
#  etcd-down      all etcd members down when raft starts; started again after 25s
#  etcd-down-one  only the etcd member co-located with one follower is down
#  isr-missing    lavinmq/isr deleted before raft starts
#  isr-stale      lavinmq/isr overwritten with a follower that lacks the newest confirmed data
#  id-missing     the leader's .clustering_id deleted (it is the one in the ISR)
#  id-foreign     a follower's .clustering_id replaced by one not in the ISR (and ISR = that follower's old id)
. $(dirname $0)/lib.sh
PRE=${PRE:-$BIN_NEW}; CASE=${CASE:-etcd-down}
cleanup_all; etcd_start 3
for i in 1 2 3; do node_init $i; node_conf $i etcd 3; done
node_start 1 $PRE; wait_amqp 1 >/dev/null; node_start 2 $PRE; node_start 3 $PRE
log "CASE=$CASE etcd ISR: $(wait_etcd_isr 3) leader=n$(etcd_leader_node)"
pub_start a 127.0.0.1; sleep 6
L=$(etcd_leader_node)
if [ $CASE = isr-stale ]; then
  # stop n2 early so it misses data confirmed after
  node_stop 2; sleep 4
fi
for i in 1 2 3; do [ $i != $L ] && node_stop $i; done; sleep 1; node_stop $L; T0=$(ts)
pub_stop a
log "etcd ISR after stop: $(ectl get lavinmq/isr --print-value-only); confirmed so far $(wc -l < $C/conf_a.txt)"
for i in 1 2 3; do node_conf $i raft 3; done
case $CASE in
  etcd-down) for i in 1 2 3; do etcd_member_stop $i; done;;
  etcd-down-one) etcd_member_stop 3;;
  isr-missing) ectl del lavinmq/isr;;
  isr-stale) ectl put lavinmq/isr 2;;
  id-missing) rm $C/n$L/.clustering_id;;
  id-foreign) printf '09' > $C/n2/.clustering_id; ectl put lavinmq/isr 2;;
esac
pub_start b 127.0.0.1,127.0.0.2,127.0.0.3 "--start 50000000"
for i in 1 2 3; do node_start $i; done
sleep 25
log "after 25s: leader n$(raft_leader_node)"
for i in 1 2 3; do echo "n$i: $(awk '/^=== start/{b=""} {b=b"\n"$0} END{print b}' $C/logs/n$i.log | grep -E "first leader|etcd backend|Leader:|Deleting|Compared" | sed -E 's/^[0-9T:.-]+Z +//' | uniq | head -8 | tr '\n' '|')"; done | cut -c1-700
case $CASE in
  etcd-down) for i in 1 2 3; do etcd_member_start $i; done; log "etcd started again";;
  isr-missing|id-missing) ;;
esac
log "all in ISR: $(wait_all_isr 3 40)s; leader n$(raft_leader_node)"
pub_stop b
log "gap: $(python3 $HERE/gap.py $C/conf_a.txt $C/conf_b.txt)"
L2=$(raft_leader_node); [ -n "$L2" ] && log "verify: $(verify 127.0.0.$L2)"
