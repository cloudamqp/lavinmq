#!/bin/bash
# Multi-node local LavinMQ cluster helper. Each node N runs as uid 100N on 127.0.0.N
# (so iptables owner/connmark rules can partition nodes on loopback).
# Usage: cluster.sh {init|start|stop|kill|stopsig|cont|pid|metric|status|leader} ...
# Env: ROOT (data root), BIN, NODES (count), BACKEND (raft|etcd), EXTRA_CFG (appended to [clustering])
ROOT=${ROOT:-/tmp/lmqf}
BIN=${BIN:-/home/user/lavinmq/bin}
NODES=${NODES:-3}
BACKEND=${BACKEND:-raft}
seeds() { seq -s, -f "127.0.0.%g" 1 "$NODES"; }
cfg() {
  local n=$1
  cat <<CFG
[main]
data_dir = $ROOT/n$n/data
control_unix_path = $ROOT/n$n/ctl.sock
metrics_http_bind = 127.0.0.$n
log_level = ${LOG_LEVEL:-info}
[amqp]
bind = 127.0.0.$n
[mqtt]
bind = 127.0.0.$n
[mgmt]
bind = 127.0.0.$n
[clustering]
enabled = true
bind = 127.0.0.$n
port = 5679
advertised_uri = tcp://127.0.0.$n:5679
CFG
  if [ "$BACKEND" = none ]; then
    sed -i 's/^enabled = true/enabled = false/' /dev/stdin 2>/dev/null
    echo "# standalone"
  elif [ "$BACKEND" = raft ]; then
    echo "seeds = $(seeds)"
    echo "password = s3cr3t"
  else
    echo "backend = etcd"
    echo "etcd_endpoints = ${ETCD_ENDPOINTS:-127.0.0.$n:2379}"
  fi
  [ -n "$EXTRA_CFG" ] && echo -e "$EXTRA_CFG"
}
start() {
  local n=$1
  mkdir -p $ROOT/n$n/data
  cfg $n > $ROOT/n$n/lavinmq.ini
  [ "$BACKEND" = none ] && sed -i 's/^enabled = true/enabled = false/' $ROOT/n$n/lavinmq.ini
  chown -R 100$n:100$n $ROOT/n$n
  local pre=
  if [ -n "$SLOWFSYNC" ]; then  # see slowfsync.c; delay ms in /tmp/lmqf-tools/fsync_n$n
    touch /tmp/lmqf-tools/fsync_n$n; chmod 644 /tmp/lmqf-tools/fsync_n$n
    pre="env LD_PRELOAD=/tmp/lmqf-tools/slowfsync.so SLOWFSYNC_CTL=/tmp/lmqf-tools/fsync_n$n SLOWFSYNC_DIR=$ROOT/n$n/data"
  fi
  setsid $pre setpriv --reuid=100$n --regid=100$n --clear-groups \
    $BIN/lavinmq -c $ROOT/n$n/lavinmq.ini >> $ROOT/n$n/log 2>&1 < /dev/null &
  echo $! > $ROOT/n$n/pid
}
pid() { cat $ROOT/n$1/pid; }
alive() { kill -0 $(pid $1) 2>/dev/null; }
metric() { curl -s -m 2 http://127.0.0.$1:15692/metrics | awk -v m="$2" '$1==m {print $2}'; }
# Role from local metrics: L (leader), F, or - (down)
role() { local v; v=$(metric $1 lavinmq_raft_is_leader); [ "$v" = 1 ] && echo L || { [ -n "$v" ] && echo F || echo -; }; }
ETCDCTL="etcdctl --endpoints=127.0.0.1:2379,127.0.0.2:2379,127.0.0.3:2379 --command-timeout=1s"
leader() {
  if [ "$BACKEND" = none ]; then echo 1; return; fi
  if [ "$BACKEND" = etcd ]; then
    $ETCDCTL get lavinmq/leader --prefix --sort-by=CREATE --order=ASCEND --limit=1 --print-value-only 2>/dev/null \
      | sed -n 's#tcp://127.0.0.\([0-9]\):.*#\1#p'
    return
  fi
  for n in $(seq 1 $NODES); do [ "$(role $n)" = L ] && { echo $n; return; }; done; }
isr_size() {
  if [ "$BACKEND" = none ]; then echo 1; return; fi
  if [ "$BACKEND" = etcd ]; then
    $ETCDCTL get lavinmq/isr --print-value-only 2>/dev/null | tr ',' '\n' | grep -c .
  else metric $1 lavinmq_raft_isr_size; fi; }
# Leader as seen through the HTTP API (works for etcd too)
api_leader() { curl -s -m 2 -u guest:guest http://127.0.0.${1:-1}:15672/api/cluster 2>/dev/null; }
case "$1" in
  init) rm -rf $ROOT; mkdir -p $ROOT; chmod 755 $ROOT ;;
  start) shift; for n in ${@:-$(seq 1 $NODES)}; do start $n; done ;;
  kill) kill -9 $(pid $2) ;;
  term) kill -TERM $(pid $2) ;;
  stopsig) kill -STOP $(pid $2) ;;
  cont) kill -CONT $(pid $2) ;;
  pid) pid $2 ;;
  alive) alive $2 ;;
  metric) metric $2 $3 ;;
  role) role $2 ;;
  leader) leader ;;
  isr) isr_size $2 ;;
  stopall) for n in $(seq 1 $NODES); do kill -9 $(pid $n) 2>/dev/null; done ;;
  ctl) n=$2; shift 2; $BIN/lavinmqctl --control-unix-path=$ROOT/n$n/ctl.sock "$@" ;;
  *) echo "unknown"; exit 1 ;;
esac
