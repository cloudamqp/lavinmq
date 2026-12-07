#!/bin/bash
# C7: rollback raft -> etcd and downgrade hazards. CASE=
#  docs        rollback per docs, same binary with backend=etcd
#  docs212     rollback per docs, downgrade to v2.12.0 (seeds removed, isr + .raft_state deleted)
#  naive212    downgrade binary to v2.12.0 only: config, etcd lavinmq/isr and .raft_state untouched,
#              while n1 (etcd ISR at migration time = {1}) is down and missed confirmed data
#  pin-keep    (C7b) backend=etcd added on the same binary, .raft_state with log kept, isr not deleted,
#              n1 stale as in naive212; then back to raft (backend line removed)
. $(dirname $0)/lib.sh
CASE=${CASE:-docs}
cleanup_all; etcd_start 3
for i in 1 2 3; do node_init $i; node_conf $i etcd 3; done
node_start 1; wait_amqp 1 >/dev/null; node_start 2; node_start 3
log "CASE=$CASE etcd ISR: $(wait_etcd_isr 3) leader=n$(etcd_leader_node)"
pub_start a 127.0.0.1 "--count 5000"; sleep 6
for i in 3 2 1; do node_stop $i; done
log "migrating; etcd ISR at stop: $(ectl get lavinmq/isr --print-value-only)"
for i in 1 2 3; do node_conf $i raft 3; node_start $i; done
log "raft all in ISR after $(wait_all_isr 3 60)s, leader n$(raft_leader_node)"
pub_start b 127.0.0.$(raft_leader_node) "--start 1000000 --count 3000"; sleep 4
RL=$(raft_leader_node)
if [ $CASE = naive212 ] || [ $CASE = pin-keep ]; then
  # n1 goes down; the cluster keeps confirming without it
  if [ "$RL" = 1 ]; then $CTL --uri=http://guest:guest@127.0.0.1:15672 transfer_leadership --wait >/dev/null 2>&1; sleep 2; RL=$(raft_leader_node); fi
  node_stop 1; log "n1 stopped; raft leader n$RL"
  pub_start c 127.0.0.$RL "--start 2000000 --count 4000"; sleep 6; pub_stop c
  log "status: $(cstatus $RL | python3 -c 'import sys,json;d=json.load(sys.stdin);print([(m["address"],m["in_isr"]) for m in d["members"]])')"
fi
log "confirmed: a=$(wc -l <$C/conf_a.txt) b=$(wc -l <$C/conf_b.txt) c=$(wc -l <$C/conf_c.txt 2>/dev/null)"
md5() { md5sum $C/n$1/.raft_state 2>/dev/null | cut -c1-8; }
log ".raft_state md5 before: n1=$(md5 1) n2=$(md5 2) n3=$(md5 3)"
# stop: followers first, leader last
for i in 1 2 3; do [ $i != $RL ] && node_stop $i; done; node_stop $RL
case $CASE in
  docs|docs212)
    ectl del lavinmq/isr
    for i in 1 2 3; do rm -f $C/n$i/.raft_state; node_conf $i etcd 3; done
    B=$BIN_NEW; [ $CASE = docs212 ] && B=$BIN_2123
    node_start $RL $B; wait_amqp $RL >/dev/null; log "former leader n$RL elected (etcd leader n$(etcd_leader_node))"
    for i in 1 2 3; do [ $i != $RL ] && node_start $i $B; done ;;
  naive212)
    for i in 1 2 3; do node_start $i $BIN_2123; sleep 1; done ;;
  pin-keep)
    for i in 1 2 3; do node_conf $i raft-etcdpin 3; node_start $i; sleep 1; done ;;
esac
log "etcd ISR: $(wait_etcd_isr 3) leader=n$(etcd_leader_node)"
EL=$(etcd_leader_node)
log ".raft_state md5 after: n1=$(md5 1) n2=$(md5 2) n3=$(md5 3)"
for i in 1 2 3; do echo "n$i: $(awk '/^=== start/{b=""} {b=b"\n"$0} END{print b}' $C/logs/n$i.log | grep -E "Deleting|Compared [0-9]+ files|Unknown setting|ISR|raft|FATAL|leader" | sed -E 's/^[0-9T:.-]+Z +//' | uniq | head -8 | tr '\n' '|')"; done | cut -c1-600
log "verify on etcd: $(verify 127.0.0.$EL)"
if [ $CASE = pin-keep ]; then
  # publish on etcd, then switch back to raft keeping the old .raft_state
  pub_start d 127.0.0.$EL "--start 3000000 --count 3000"; sleep 5; pub_stop d
  # n1 now goes down again and misses data confirmed on etcd
  log "back to raft: stopping all (leader n$EL last)"
  for i in 1 2 3; do [ $i != $EL ] && node_stop $i; done; node_stop $EL
  for i in 1 2 3; do node_conf $i raft 3; node_start $i; sleep 1; done
  log "raft: $(wait_all_isr 3 60)s leader n$(raft_leader_node)"
  for i in 1 2 3; do echo "n$i: $(awk '/^=== start/{b=""} {b=b"\n"$0} END{print b}' $C/logs/n$i.log | grep -E "Deleting|Compared [0-9]+ files|first leader|Leader:|FATAL|conflict" | sed -E 's/^[0-9T:.-]+Z +//' | uniq | head -6 | tr '\n' '|')"; done | cut -c1-600
  log "verify after back to raft (d published after verify drained a-c): $(python3 $HERE/drain.py 127.0.0.$(raft_leader_node) q $C/conf_d.txt 2>&1 | tail -1)"
fi
