#!/bin/bash
# Local 3-node LavinMQ-on-etcd test harness, CloudAMQP-like config.
# Node n: loopback 127.0.0.n, same ports on each; co-located etcd member on 127.0.0.n:2379.
# Binaries: BIN_<ver>=dir containing bin/lavinmq. Versions: new, v2.12.0, v2.11.3, v2.10.7
set -u
B=${B:-/tmp/bt}
REPO=/home/user/lavinmq
declare -A BIN=([depr]=/tmp/depr [new]=$REPO [v2.12.0]=/tmp/v2.12.0 [v2.11.3]=/tmp/v2.11.3 [v2.10.7]=/tmp/v2.10.7)
ETCD=${ETCD:-etcd}

etcd_start() { # $1 = member count
  local n=${1:-3} cl=""
  for i in $(seq 1 "$n"); do cl+="e$i=http://127.0.0.$i:2380,"; done
  for i in $(seq 1 "$n"); do
    mkdir -p "$B/etcd$i"
    nohup $ETCD --name e$i --data-dir "$B/etcd$i" \
      --listen-client-urls http://127.0.0.$i:2379 --advertise-client-urls http://127.0.0.$i:2379 \
      --listen-peer-urls http://127.0.0.$i:2380 --initial-advertise-peer-urls http://127.0.0.$i:2380 \
      --initial-cluster "${cl%,}" --initial-cluster-state new >"$B/etcd$i.log" 2>&1 &
    echo $! >"$B/etcd$i.pid"
  done
  for _ in $(seq 1 60); do
    ETCDCTL_API=3 etcdctl --endpoints=127.0.0.1:2379 endpoint health --cluster >/dev/null 2>&1 && return 0; sleep 0.5; done
  echo "etcd not healthy"; return 1
}
etcd_stop() { for f in "$B"/etcd*.pid; do p=$(cat "$f" 2>/dev/null) || continue; kill "$p" 2>/dev/null; while kill -0 "$p" 2>/dev/null; do sleep 0.1; done; rm -f "$f"; done; }
ectl() { ETCDCTL_API=3 etcdctl --endpoints=127.0.0.1:2379,127.0.0.2:2379,127.0.0.3:2379 "$@"; }

# conf n [extra-clustering-lines]
conf() {
  local n=$1; shift
  local adv="advertised_uri = tcp://127.0.0.$n:5679"
  [ "${NO_ADV:-}" = 1 ] && adv=""
  cat >"$B/n$n.ini" <<EOF
[main]
data_dir = $B/d$n
log_level = ${LOG_LEVEL:-info}
metrics_http_bind = 127.0.0.$n
control_unix_path = $B/ctl$n.sock
tls_cert = $B/cert.pem
tls_key = $B/key.pem
[amqp]
bind = 127.0.0.$n
port = 5672
tls_port = 5671
unix_path = $B/amqp$n.sock
[mqtt]
bind = 127.0.0.$n
port = 1883
tls_port = 8883
unix_path = $B/mqtt$n.sock
[mgmt]
bind = 127.0.0.$n
port = 15672
tls_port = 15671
unix_path = $B/http$n.sock
[clustering]
enabled = true
bind = ${CL_BIND:-127.0.0.$n}
port = 5679
$adv
etcd_endpoints = 127.0.0.$n:2379
$*
EOF
}

start() { # n ver
  local n=$1 v=$2
  mkdir -p "$B/d$n"
  [ -f "$B/d$n/.clustering_id" ] || printf '0%s' "$n" >"$B/d$n/.clustering_id"
  [ -f "$B/n$n.ini" ] || conf "$n"
  echo "=== $(date +%T.%3N) start $v" >>"$B/n$n.log"
  if [ "${OWN_HOSTNAME:-}" = 1 ]; then # per-node hostname nN, resolving to 127.0.0.N
    nohup unshare -u -m sh -c "hostname n$n; mount --bind $B/hosts /etc/hosts; exec ${BIN[$v]}/bin/lavinmq -c $B/n$n.ini" >>"$B/n$n.log" 2>&1 &
  else
    nohup "${BIN[$v]}/bin/lavinmq" -c "$B/n$n.ini" >>"$B/n$n.log" 2>&1 &
  fi
  echo $! >"$B/n$n.pid"; echo "$v" >"$B/n$n.ver"
}
stop() { # graceful
  local n=$1 p; p=$(cat "$B/n$n.pid" 2>/dev/null) || return 0
  kill -TERM "$p" 2>/dev/null
  for _ in $(seq 1 600); do kill -0 "$p" 2>/dev/null || break; sleep 0.1; done
  kill -0 "$p" 2>/dev/null && { echo "node $n did not stop in 60s, kill -9"; kill -9 "$p"; }
  echo "=== $(date +%T.%3N) stopped" >>"$B/n$n.log"; rm -f "$B/n$n.pid"
}
kill9() { local n=$1; kill -9 "$(cat "$B/n$n.pid")"; echo "=== $(date +%T.%3N) kill -9" >>"$B/n$n.log"; rm -f "$B/n$n.pid"; }
alive() { local p; p=$(cat "$B/n$1.pid" 2>/dev/null) && kill -0 "$p" 2>/dev/null; }

leader() { ectl get --prefix --sort-by=CREATE --order=ASCEND --print-value-only lavinmq/leader 2>/dev/null | head -1; }
isr() { ectl get --print-value-only lavinmq/isr 2>/dev/null; }
# like CloudAMQP's check: all members (3) in the ISR
wait_isr() { local want=${1:-3}; for _ in $(seq 1 600); do
  local c; c=$(isr | tr ',' '\n' | grep -c .); [ "$c" -ge "$want" ] && return 0; sleep 0.5; done; return 1; }
wait_serving() { # wait until some node accepts AMQP through 127.0.0.$1
  for _ in $(seq 1 600); do curl -s -m 1 -u t:t "http://127.0.0.$1:15672/api/overview" -o /dev/null -w '%{http_code}' | grep -q 200 && return 0; sleep 0.2; done; return 1; }
status() {
  echo "leader=$(leader) isr=$(isr)"
  for n in 1 2 3; do printf 'n%s %s %s\n' $n "$(cat "$B/n$n.ver" 2>/dev/null)" "$(alive $n && echo up || echo down)"; done
}
wipe() { stop 1; stop 2; stop 3; etcd_stop; sleep 1; rm -rf "$B"/d? "$B"/etcd? "$B"/n?.* "$B"/*.sock; }

"$@"
