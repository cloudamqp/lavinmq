#!/bin/bash
# C8: can cluster_status --format json / GET /api/cluster replace the etcd "all replicas in sync" check?
# check = leader set && every member in_isr && caught_up
. $(dirname $0)/lib.sh
check() { python3 -c '
import sys,json
try: d=json.load(sys.stdin)
except Exception as e: print("unparseable:", sys.stdin.read()[:80]); sys.exit()
m=d.get("members",[])
ok=bool(d.get("leader")) and len(m)>0 and all(x.get("in_isr") and x.get("caught_up") for x in m)
print(("IN-SYNC" if ok else "NOT-IN-SYNC"), "leader=%s"%d.get("leader"), [(x["address"].split(":")[0][-1], x.get("role")[0], int(bool(x.get("in_isr"))), int(bool(x.get("caught_up"))), x.get("match_index")) for x in m], "local" if d.get("local") else "")'; }
show() { log "$1"; for i in 1 2 3; do
  echo "   api n$i: $(api_cluster $i | check)"; done
  echo "   ctl-uri n1: $(cstatus 1 | check)"
  for i in 1 2 3; do echo "   ctl-local n$i: $(cstatus_local $i | check)"; done
  echo "   unix-http n2: $(curl -s -m 3 -u guest:guest --unix-socket $C/http2.sock http://localhost/api/cluster | check)"
}
cleanup_all
for i in 1 2 3; do node_init $i; node_conf $i raft 3; node_start $i; done
wait_all_isr 3 60 >/dev/null
RL=$(raft_leader_node); F=$(( RL % 3 + 1 ))
show "healthy (leader n$RL)"
node_stop $F; sleep 3
show "follower n$F stopped, idle cluster (no writes)"
python3 $HERE/pub.py --hosts 127.0.0.$RL --out $C/conf_x.txt --count 1 2>/dev/null
sleep 2
show "follower n$F stopped, after 1 confirmed publish"
python3 $HERE/pub.py --hosts 127.0.0.$RL --out $C/conf_x.txt --count 60000 --size 2000 2>/dev/null
node_start $F; sleep 1.5
show "follower n$F restarting with 120MB backlog (1.5s after start)"
wait_all_isr 3 120 >/dev/null; sleep 1
show "after resync"
F2=$(( F % 3 + 1 )); [ $F2 = $RL ] && F2=$(( F2 % 3 + 1 ))
kill -STOP $(cat $C/n$F2.pid); sleep 5
show "follower n$F2 SIGSTOPped 5s (hung), idle"
python3 $HERE/pub.py --hosts 127.0.0.$RL --out $C/conf_x.txt --count 1 2>/dev/null & sleep 8
show "follower n$F2 SIGSTOPped, 1 publish pending/acked?"
kill -CONT $(cat $C/n$F2.pid); sleep 5
show "n$F2 resumed"
node_stop $RL; sleep 0.5
show "leader n$RL stopped 0.5s ago"
sleep 5
show "leader n$RL stopped 5.5s ago"
node_stop 1; node_stop 2; node_stop 3; node_start 1; sleep 3
show "only n1 running of 3 (no quorum)"
