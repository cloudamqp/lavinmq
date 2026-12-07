#!/bin/bash
# C1 variant, CloudAMQP single node: clustering bind all interfaces, advertised_uri tcp://<hostname>:5679,
# etcd defaults (localhost:2379), seeds = own hostname. (bind = :: unavailable here: no IPv6; uses 0.0.0.0)
. $(dirname $0)/lib.sh
cleanup_all
nohup etcd --name e1 --data-dir $C/etcd1 >> $C/logs/etcd1.log 2>&1 & echo $! > $C/etcd1.pid; sleep 2
node_init 1
cat > $C/n1.ini <<EOF2
[main]
data_dir = $C/n1
control_unix_path = $C/ctl1.sock
[mgmt]
unix_path = $C/http1.sock
[amqp]
bind = 127.0.0.1
unix_path = $C/amqp1.sock
[clustering]
enabled = true
bind = 0.0.0.0
port = 5679
advertised_uri = tcp://$(hostname):5679
EOF2
node_start 1 $BIN_2113; wait_amqp 1 >/dev/null
python3 $HERE/pub.py --hosts 127.0.0.1 --out $C/conf_a.txt --count 3000 2>/dev/null; node_stop 1
printf 'seeds = %s\npassword = %s\n' "$(hostname)" "$PW" >> $C/n1.ini
node_start 1; log "raft up: $(wait_amqp 1)s"; sleep 2
log "$(cstatus_local 1 | cut -c1-300)"
grep -E "WARN|ERROR|FATAL" $C/logs/n1.log | grep -v "mmap\|max_map\|limits" | sed -E 's/^[0-9T:.-]+Z +//' | sort -u
log "verify: $(verify 127.0.0.1)"
