#!/bin/bash
# node.sh start N [clustering-extra-ini-lines...] | stop N | kill N | ctl N args...
# Node N: 127.0.0.N, data $D/nN/data, log $D/nN/log, ctl sock $D/nN/ctl.sock
D=${D:-/tmp/claude-0/s/123672860393/scratchpad/d}
B=/home/user/lavinmq/bin
cmd=$1; n=$2; shift 2
dir=$D/n$n; mkdir -p $dir/data
IP=${IP:-127.0.0.$n}
case $cmd in
start)
  cat > $dir/lavinmq.ini <<INI
[main]
data_dir = $dir/data
control_unix_path = $dir/ctl.sock
metrics_http_bind = $IP
log_level = info
[amqp]
bind = $IP
[mqtt]
bind = $IP
[mgmt]
bind = $IP
[clustering]
enabled = true
bind = $IP
port = 5679
advertised_uri = tcp://$IP:5679
INI
  for l in "$@"; do echo "$l" >> $dir/lavinmq.ini; done
  echo "=== start $(date -u +%T.%3N) $*" >> $dir/log
  nohup $B/lavinmq -c $dir/lavinmq.ini >> $dir/log 2>&1 < /dev/null &
  echo $! > $dir/pid ;;
stop) kill -TERM $(cat $dir/pid) 2>/dev/null; for i in $(seq 100); do kill -0 $(cat $dir/pid) 2>/dev/null || break; sleep 0.2; done; echo "=== stopped $(date -u +%T.%3N)" >> $dir/log ;;
kill) kill -9 $(cat $dir/pid) 2>/dev/null; echo "=== killed $(date -u +%T.%3N)" >> $dir/log ;;
ctl) $B/lavinmqctl --control-unix-path=$dir/ctl.sock "$@" 2>&1 ;;
esac
