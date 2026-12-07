# Helpers for running loopback raft clusters. Node N listens on 127.0.0.N.
ROOT=/home/user/lavinmq
S=${S:-/tmp/claude-0/s/498641313763/scratchpad/run}
LMQ=${LMQ:-$ROOT/bin/lavinmq}
CTL=$ROOT/bin/lavinmqctl
mkdir -p $S
SEEDS=${SEEDS:-127.0.0.1,127.0.0.2,127.0.0.3}
ts() { date +%H:%M:%S.%3N; }
# start N [datadir] [extra args...]
start() {
  local n=$1; local dd=${2:-$S/d$n}; shift; shift || true
  mkdir -p $dd
  echo "$(ts) start node $n dd=$dd $*" | tee -a $S/events.log
  mkdir -p /sys/fs/cgroup/unified/lmq$n
  nohup sh -c "echo \$\$ > /sys/fs/cgroup/unified/lmq$n/cgroup.procs; exec \"\$0\" \"\$@\"" $LMQ --data-dir=$dd --control-unix-path=$S/ctl$n.sock --bind=127.0.0.$n --metrics-http-bind=127.0.0.$n \
    --clustering --clustering-bind=127.0.0.$n --clustering-port=5679 --clustering-advertised-uri=tcp://127.0.0.$n:5679 \
    --clustering-password=s3cr3t --clustering-seeds=$SEEDS "$@" >> $S/log$n.log 2>&1 &
  echo $! > $S/pid$n
}
stopn() { local n=$1; echo "$(ts) stop node $n" | tee -a $S/events.log; kill -TERM $(cat $S/pid$n) 2>/dev/null; while kill -0 $(cat $S/pid$n) 2>/dev/null; do sleep 0.1; done; echo "$(ts) stopped node $n" | tee -a $S/events.log; }
kill9() { local n=$1; echo "$(ts) kill -9 node $n" | tee -a $S/events.log; kill -9 $(cat $S/pid$n) 2>/dev/null; sleep 0.2; }
ctl() { local n=$1; shift; $CTL --uri=http://guest:guest@127.0.0.$n:15672 "$@"; }
lctl() { local n=$1; shift; $CTL --control-unix-path=$S/ctl$n.sock "$@"; }
api() { local n=$1; shift; curl -s -u guest:guest "http://127.0.0.$n:15672$@"; }
status() { api ${1:-1} /api/cluster | python3 -m json.tool; }
# wait until GET /api/cluster on node N shows leader set
wait_leader() { local n=${1:-1}; for i in $(seq 1 600); do l=$(api $n /api/cluster 2>/dev/null | python3 -c 'import json,sys;d=json.load(sys.stdin);print(d.get("leader") or "")' 2>/dev/null); [ -n "$l" ] && { echo $l; return 0; }; sleep 0.2; done; return 1; }
# wait until member with address ADDR is in_isr (asking node N)
wait_isr() { local n=$1 addr=$2; for i in $(seq 1 ${3:-3000}); do api $n /api/cluster 2>/dev/null | python3 -c '
import json,sys
d=json.load(sys.stdin); a=sys.argv[1]
ok=[m for m in d.get("members",[]) if a in str(m.get("address","")) and m.get("in_isr")]
sys.exit(0 if ok else 1)' $addr && return 0; sleep 0.2; done; return 1; }
lg_start() { local out=$1 uris=$2; rm -f $out/stop; mkdir -p $out; nohup $ROOT/review/E/bin/loadgen $uris ${QUEUE:-q} $out ${RATE:-500} ${SIZE:-256} >/dev/null 2>&1 & echo $! > $out/pid; }
lg_stop() { local out=$1; touch $out/stop; while kill -0 $(cat $out/pid) 2>/dev/null; do sleep 0.2; done; tail -1 $out/loadgen.log; }
drain() { local out=$1 n=$2; $ROOT/review/E/bin/drain amqp://test:test@127.0.0.$n ${QUEUE:-q} $out/drained.txt; $ROOT/review/E/verify.sh $out; }
killall_nodes() { pkill -9 -f "lavinmq --data-dir" ; sleep 0.5; }
# poll local (control socket) view of nodes in $NODES every 0.5 s, compact line per poll
poller_start() {
  local out=$1
  nohup python3 -u $ROOT/review/E/poller.py $S "${NODES:-1 2 3}" > $out/status.log 2>&1 &
  echo $! > $out/poller.pid
}
poller_stop() { kill $(cat $1/poller.pid) 2>/dev/null; }
mkuser() { api $1 /api/users/test -X PUT -H 'content-type: application/json' -d '{"password":"test","tags":"administrator"}'; api $1 /api/permissions/%2f/test -X PUT -H 'content-type: application/json' -d '{"configure":".*","write":".*","read":".*"}'; }
# partition node A from node B on the clustering ports (5679 replication, 5680 raft), both directions
partition() { local a=$1 b=$2; for p in "127.0.0.$a 127.0.0.$b" "127.0.0.$b 127.0.0.$a"; do set -- $p
  iptables -A INPUT -s $1 -d $2 -p tcp --dport 5679:5680 -j DROP; iptables -A INPUT -s $1 -d $2 -p tcp --sport 5679:5680 -j DROP; done
  echo "$(ts) partition $a <-> $b" | tee -a $S/events.log; }
heal() { iptables -F INPUT; echo "$(ts) healed all partitions" | tee -a $S/events.log; }
# Real network partition of node N from the cluster ports (5679/5680): drop its outgoing packets
# (matched by cgroup, since all loopback connections originate from 127.0.0.1) and inbound to it.
# Nodes are started in cgroup lmqN (a socket keeps the cgroup it was created in).
cpart() { local n=$1
  iptables -A OUTPUT -m cgroup --path lmq$n -p tcp -m multiport --dports 5679,5680 -j DROP
  iptables -A OUTPUT -m cgroup --path lmq$n -p tcp -m multiport --sports 5679,5680 -j DROP
  iptables -A INPUT -d 127.0.0.$n -p tcp -m multiport --dports 5679,5680 -j DROP
  echo "$(ts) network-partition node $n" | tee -a $S/events.log; }
cheal() { iptables -F OUTPUT; iptables -F INPUT; echo "$(ts) healed partition" | tee -a $S/events.log; }
