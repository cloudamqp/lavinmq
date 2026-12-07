#!/bin/bash
# Harness for workstream A: CloudAMQP-style nodes on loopback 127.0.0.N.
#   cluster.sh conf  <mode> <N> <nodes>   write $W/nodeN/lavinmq.ini (mode: standalone|etcd|raft)
#   cluster.sh start <bin> <N>            start node N in the background (log: $W/nodeN/lavinmq.log)
#   cluster.sh stop  <N> [signal]         stop node N (TERM by default), wait for exit, print rc
#   cluster.sh etcd  <members>            start a 1 or 3 member etcd on 127.0.0.M:2379
#   cluster.sh etcd-stop [M]              stop etcd member M (all without M)
#   cluster.sh nginx <nodes>              nginx: 127.0.0.N:5671 (TLS) -> nodeN/amqp.sock, :8883 -> mqtt.sock,
#                                         :15671 (TLS) -> nodeN/http.sock, all with proxy_protocol for AMQP/MQTT
#   cluster.sh leader                     print the node whose /api/overview answers as leader (via raw TCP mgmt)
# W defaults to the scratchpad cluster dir.
set -e
W=${W:-/tmp/claude-0/s/533380598221/scratchpad/cl}
CERTS=${CERTS:-/tmp/claude-0/s/533380598221/scratchpad/certs}
ETCD=${ETCD:-etcd}
mkdir -p "$W"
cmd=$1; shift

conf() {
  local mode=$1 n=$2 nodes=$3 d="$W/node$1"
  d="$W/node$n"; mkdir -p "$d"
  local seeds; seeds=$(seq -s, -f "127.0.0.%g" 1 "$nodes")
  cat > "$d/lavinmq.ini" <<EOF
[main]
data_dir = $d/data
control_unix_path = $d/ctl.sock
metrics_http_bind = 127.0.0.$n
log_level = info

[amqp]
bind = 127.0.0.$n
port = 5672
tls_port = -1
unix_path = $d/amqp.sock

[mqtt]
bind = 127.0.0.$n
port = 1883
tls_port = -1
unix_path = $d/mqtt.sock

[mgmt]
bind = 127.0.0.$n
port = 15672
tls_port = -1
unix_path = $d/http.sock
EOF
  if [ -n "${NATIVE_TLS:-}" ]; then
    sed -i "s|^tls_port = -1|tls_port = PORT|" "$d/lavinmq.ini"
    sed -i "0,/tls_port = PORT/s//tls_port = 5671/; 0,/tls_port = PORT/s//tls_port = 8883/; s/tls_port = PORT/tls_port = -1/" "$d/lavinmq.ini"
    sed -i "s|^\[main\]|[main]\ntls_cert = $CERTS/cert.pem\ntls_key = $CERTS/key.pem|" "$d/lavinmq.ini"
  fi
  if [ "$mode" != standalone ]; then
    cat >> "$d/lavinmq.ini" <<EOF

[clustering]
enabled = true
bind = 127.0.0.$n
port = 5679
advertised_uri = tcp://127.0.0.$n:5679
EOF
  fi
  if [ "$mode" = etcd ]; then
    echo "etcd_endpoints = 127.0.0.$n:2379" >> "$d/lavinmq.ini"
  fi
  if [ "$mode" = raft ]; then
    printf 'seeds = %s\npassword = s3cr3t-test\n' "$seeds" >> "$d/lavinmq.ini"
  fi
  printf '%02d' "$n" > /dev/null
}

start() {
  local bin=$1 n=$2 d="$W/node$2"
  echo "=== start $(date +%T.%N | cut -c1-12) $bin" >> "$d/lavinmq.log"
  ( "$bin" -c "$d/lavinmq.ini" >> "$d/lavinmq.log" 2>&1 & echo $! > "$d/pid"; wait $!
    echo "=== exit rc=$? at $(date +%T.%N | cut -c1-12)" >> "$d/lavinmq.log" ) > /dev/null 2>&1 &
  sleep 0.1
}

stop() {
  local n=$1 sig=${2:-TERM} d="$W/node$1"
  local pid; pid=$(cat "$d/pid" 2>/dev/null) || return 0
  kill -"$sig" "$pid" 2>/dev/null || true
  while kill -0 "$pid" 2>/dev/null; do sleep 0.2; done
  echo "node$n stopped"
}

etcd_start() {
  local m=$1 cluster="" i
  for i in $(seq 1 "$m"); do cluster+="e$i=http://127.0.0.$i:2380,"; done
  cluster=${cluster%,}
  for i in $(seq 1 "$m"); do
    mkdir -p "$W/etcd$i"
    nohup "$ETCD" --name "e$i" --data-dir "$W/etcd$i/data" \
      --listen-client-urls "http://127.0.0.$i:2379" --advertise-client-urls "http://127.0.0.$i:2379" \
      --listen-peer-urls "http://127.0.0.$i:2380" --initial-advertise-peer-urls "http://127.0.0.$i:2380" \
      --initial-cluster "$cluster" --initial-cluster-state new >> "$W/etcd$i/etcd.log" 2>&1 &
    echo $! > "$W/etcd$i/pid"
  done
}

etcd_stop() {
  local i
  for f in "$W"/etcd${1:-*}/pid; do
    [ -f "$f" ] || continue
    kill "$(cat "$f")" 2>/dev/null || true
    rm -f "$f"
  done
}

nginx_conf() {
  local nodes=$1 i
  local c="$W/nginx.conf"
  {
    echo "load_module /usr/lib/nginx/modules/ngx_stream_module.so;"
    echo "user root; worker_processes 1; pid $W/nginx.pid; error_log $W/nginx-error.log info;"
    echo "events { worker_connections 4096; }"
    echo "stream {"
    echo "  log_format basic '\$remote_addr [\$time_local] \$protocol \$status \$bytes_sent \$bytes_received \$session_time \$upstream_addr';"
    echo "  access_log $W/nginx-stream.log basic;"
    echo "  ssl_certificate $CERTS/cert.pem; ssl_certificate_key $CERTS/key.pem;"
    for i in $(seq 1 "$nodes"); do
      echo "  server { listen 127.0.0.$i:5671 ssl; proxy_pass unix:$W/node$i/amqp.sock; proxy_protocol on; }"
      echo "  server { listen 127.0.0.$i:8883 ssl; proxy_pass unix:$W/node$i/mqtt.sock; proxy_protocol on; }"
    done
    echo "}"
    echo "http { access_log off; client_body_temp_path $W/nginx-tmp; proxy_temp_path $W/nginx-tmp;"
    echo "  fastcgi_temp_path $W/nginx-tmp; uwsgi_temp_path $W/nginx-tmp; scgi_temp_path $W/nginx-tmp;"
    for i in $(seq 1 "$nodes"); do
      echo "  server { listen 127.0.0.$i:15671 ssl; ssl_certificate $CERTS/cert.pem; ssl_certificate_key $CERTS/key.pem;"
      echo "    location / { proxy_pass http://unix:$W/node$i/http.sock; proxy_set_header X-Forwarded-For \$remote_addr; } }"
    done
    echo "}"
  } > "$c"
  mkdir -p "$W/nginx-tmp"
  if [ -f "$W/nginx.pid" ] && kill -0 "$(cat "$W/nginx.pid")" 2>/dev/null; then
    nginx -c "$c" -s reload
  else
    nginx -c "$c"
  fi
}

case $cmd in
  conf) conf "$@" ;;
  start) start "$@" ;;
  stop) stop "$@" ;;
  etcd) etcd_start "$@" ;;
  etcd-stop) etcd_stop "$@" ;;
  nginx) nginx_conf "$@" ;;
  *) echo "unknown $cmd"; exit 1 ;;
esac
