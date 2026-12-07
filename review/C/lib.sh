# Harness for multi-node LavinMQ + co-located etcd on loopback IPs 127.0.0.N.
# Source it: . lib.sh
C=${C:-/tmp/c}
REPO=${REPO:-/home/user/lavinmq}
BIN_NEW=$REPO/bin/lavinmq
CTL=$REPO/bin/lavinmqctl
BIN_2123=/tmp/v2.12.0/bin/lavinmq
BIN_2113=/tmp/v2.11.3/bin/lavinmq
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PW=s3cr3t-migration
mkdir -p $C/logs
ts() { date +%s.%N | cut -c1-14; }
log() { echo "[$(date +%T)] $*" | tee -a $C/logs/run.log; }

# etcd_start N : N-member etcd cluster, member i at 127.0.0.i:2379/2380
etcd_start() {
  local n=$1 init=""
  for i in $(seq 1 $n); do init+="e$i=http://127.0.0.$i:2380,"; done
  for i in $(seq 1 $n); do etcd_member_start $i "${init%,}"; done
  for i in $(seq 1 $n); do
    for t in $(seq 50); do etcdctl --endpoints=127.0.0.$i:2379 endpoint health >/dev/null 2>&1 && break; sleep 0.2; done
  done
}
etcd_member_start() {
  local i=$1 init=$2
  [ -n "$init" ] && echo "$init" > $C/etcd_init || init=$(cat $C/etcd_init)
  nohup etcd --name e$i --data-dir $C/etcd$i --listen-client-urls http://127.0.0.$i:2379 \
    --advertise-client-urls http://127.0.0.$i:2379 --listen-peer-urls http://127.0.0.$i:2380 \
    --initial-advertise-peer-urls http://127.0.0.$i:2380 --initial-cluster "$init" \
    --initial-cluster-state new --initial-cluster-token lmq >> $C/logs/etcd$i.log 2>&1 &
  echo $! > $C/etcd$i.pid
}
etcd_member_stop() { kill $(cat $C/etcd$1.pid) 2>/dev/null; sleep 0.5; }
ectl() { etcdctl --endpoints=127.0.0.1:2379,127.0.0.2:2379,127.0.0.3:2379 "$@"; }

# node_conf i mode(etcd|raft|raft-etcdpin) seeds_n [extra ini lines for [clustering]]
node_conf() {
  local i=$1 mode=$2 n=${3:-3}; shift 3; local extra="$*"
  local seeds=$(seq -s, -f "127.0.0.%g" 1 $n)
  {
    echo "[main]"; echo "data_dir = $C/n$i"; echo "control_unix_path = $C/ctl$i.sock"
    echo "metrics_http_bind = 127.0.0.$i"; echo "log_level = info"
    echo "[mgmt]"; echo "bind = 127.0.0.$i"; echo "unix_path = $C/http$i.sock"
    echo "[amqp]"; echo "bind = 127.0.0.$i"; echo "unix_path = $C/amqp$i.sock"
    echo "[mqtt]"; echo "bind = 127.0.0.$i"; echo "unix_path = $C/mqtt$i.sock"
    echo "[clustering]"; echo "enabled = true"; echo "bind = 127.0.0.$i"; echo "port = 5679"
    echo "advertised_uri = tcp://127.0.0.$i:5679"
    echo "etcd_endpoints = 127.0.0.$i:2379"
    case $mode in
      raft) echo "seeds = $seeds"; echo "password = $PW";;
      raft-etcdpin) echo "seeds = $seeds"; echo "password = $PW"; echo "backend = etcd";;
    esac
    [ -n "$extra" ] && printf '%b\n' "$extra"
  } > $C/n$i.ini
}
# node_init i : CloudAMQP style .clustering_id "0i"
node_init() { mkdir -p $C/n$1; printf '0%s' $1 > $C/n$1/.clustering_id; }
node_start() { # node_start i [bin]
  local i=$1 bin=${2:-$BIN_NEW}
  echo "=== start $(date +%T.%N) bin=$bin" >> $C/logs/n$i.log
  nohup $bin -c $C/n$i.ini >> $C/logs/n$i.log 2>&1 &
  echo $! > $C/n$i.pid
}
node_stop() { # graceful SIGTERM, wait
  local p=$(cat $C/n$1.pid 2>/dev/null); [ -z "$p" ] && return
  kill $p 2>/dev/null; for t in $(seq 300); do kill -0 $p 2>/dev/null || break; sleep 0.1; done
  kill -0 $p 2>/dev/null && { log "node $1 did not stop, KILL"; kill -9 $p; }
  rm -f $C/n$1.pid
}
node_kill() { kill -9 $(cat $C/n$1.pid) 2>/dev/null; rm -f $C/n$1.pid; }
alive() { kill -0 $(cat $C/n$1.pid 2>/dev/null) 2>/dev/null; }
cstatus() { timeout 5 $CTL --uri=http://guest:guest@127.0.0.$1:15672 cluster_status --format json 2>&1; }
cstatus_local() { timeout 5 $CTL --control-unix-path=$C/ctl$1.sock cluster_status --format json 2>&1; }
api_cluster() { curl -s -m 3 -u guest:guest http://127.0.0.$1:15672/api/cluster; }
# etcd leader: prints the URI in lavinmq/leader
etcd_leader() { ectl get --prefix lavinmq/leader --sort-by=CREATE --order=ASCEND --print-value-only 2>/dev/null | head -1; }
# wait until an AMQP connection to 127.0.0.$1 works, prints seconds waited
wait_amqp() {
  local t0=$(ts) h=${1:-1}
  for t in $(seq 1200); do
    python3 -c "import pika;pika.BlockingConnection(pika.ConnectionParameters('127.0.0.$h',socket_timeout=2,connection_attempts=1)).close()" 2>/dev/null && { echo "$(echo "$(ts) - $t0" | bc)"; return 0; }
    sleep 0.25
  done; echo timeout; return 1
}
cleanup_all() {
  for f in $C/n*.pid; do [ -f "$f" ] && kill -9 $(cat $f) 2>/dev/null; done
  for f in $C/etcd*.pid; do [ -f "$f" ] && kill -9 $(cat $f) 2>/dev/null; done
  pkill -9 -f "lavinmq -c $C" 2>/dev/null; pkill -9 -f "etcd --name e" 2>/dev/null
  sleep 0.5; rm -rf $C; mkdir -p $C/logs
}
pub_start() { # pub_start name hosts
  nohup python3 $HERE/pub.py --hosts $2 --out $C/conf_$1.txt ${3:-} 2>> $C/logs/pub_$1.log &
  echo $! > $C/pub_$1.pid
}
pub_stop() { kill $(cat $C/pub_$1.pid) 2>/dev/null; for t in $(seq 100); do kill -0 $(cat $C/pub_$1.pid) 2>/dev/null || break; sleep 0.1; done; }
verify() { for h in ${1} 127.0.0.1 127.0.0.2 127.0.0.3; do python3 $HERE/drain.py $h q $C/conf_*.txt 2>$C/logs/drain.err && return; done; echo "drain failed: $(tail -1 $C/logs/drain.err)"; }
# wait_all_isr N [timeout_s]: until /api/cluster shows a leader and N members all in_isr; prints secs
wait_all_isr() {
  local n=$1 to=${2:-300} t0=$(ts)
  while (( $(echo "$(ts) - $t0 < $to" | bc) )); do
    for i in $(seq 1 $n); do
      local j=$(api_cluster $i 2>/dev/null)
      if [ -n "$j" ] && echo "$j" | python3 -c "import sys,json;d=json.load(sys.stdin);m=d.get('members',[]);sys.exit(0 if d.get('leader') and len(m)==$n and all(x.get('in_isr') for x in m) else 1)" 2>/dev/null; then
        echo "$(echo "$(ts) - $t0" | bc)"; return 0; fi
    done; sleep 0.5
  done; echo timeout; return 1
}
# etcd-mode: wait until lavinmq/isr has N ids
wait_etcd_isr() {
  local n=$1
  for t in $(seq 600); do
    local v=$(ectl get lavinmq/isr --print-value-only 2>/dev/null)
    [ $(echo "$v" | tr ',' '\n' | grep -c .) -ge $n ] && { echo "$v"; return 0; }; sleep 0.5
  done; echo "timeout isr=$v"; return 1
}
etcd_leader_node() { etcd_leader | sed -E 's#tcp://127\.0\.0\.([0-9]+):.*#\1#'; }
raft_leader_node() { for i in $(seq 1 ${1:-3}); do api_cluster $i | python3 -c "import sys,json;print(json.load(sys.stdin)['leader'].split(':')[0].split('.')[-1])" 2>/dev/null && return; done; }
sync_summary() { # per node: lines about sync after the last start
  for i in $(seq 1 ${1:-3}); do
    echo "n$i: $(awk '/^=== start/{buf=""} {buf=buf"\n"$0} END{print buf}' $C/logs/n$i.log | grep -E "Compared [0-9]+ files|Bulk synchronised|Fully synchronised|Received all|Deleting|Leader:|first leader|etcd backend|Elected|ISR" | sed -E 's/^[0-9T:.-]+Z +//' | head -12 | tr '\n' '|')"
  done
}
