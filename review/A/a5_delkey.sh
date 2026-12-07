#!/bin/bash
# A5b: 1-node etcd, delete the leader's election key while it serves with publishers running
set -u
BIN=$(readlink -f "$1"); A=$(cd "$(dirname "$0")" && pwd); S=/tmp/claude-0/s/533380598221/scratchpad
export W=$S/a5del-$(basename "$(dirname "$(dirname "$BIN")")"); M=$S/msgcheck
"$A/clean.sh"; rm -rf "$W"; "$A/cluster.sh" etcd 1; sleep 2; "$A/cluster.sh" conf etcd 1 1; "$A/cluster.sh" start "$BIN" 1; "$A/cluster.sh" nginx 1 >/dev/null 2>&1
for i in $(seq 1 60); do curl -sf -u guest:guest 127.0.0.1:15672/api/whoami > /dev/null && break; sleep 0.5; done
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/users/test -d '{"password":"test","tags":"administrator"}'
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/permissions/%2f/test -d '{"configure":".*","read":".*","write":".*"}'
T0=$(date +%s)
python3 "$A/conn_loop.py" 40 amqp 1 > "$W/conn_loop.txt" 2>&1 &
( while [ $(( $(date +%s) - T0 )) -lt 40 ]; do timeout 20 "$M" publish amqp://test:test@127.0.0.1 p 2 100 "$W/ids.txt" > /dev/null 2>&1 || { echo "$(( $(date +%s) - T0 ))s publish batch failed" >> "$W/pub.txt"; sleep 0.5; }; done ) &
PUB=$!
sleep 8; echo "t+$(( $(date +%s) - T0 ))s deleting $(etcdctl --endpoints=127.0.0.1:2379 get --prefix lavinmq/leader --keys-only | head -1)"
etcdctl --endpoints=127.0.0.1:2379 del --prefix lavinmq/leader
wait $PUB; sleep 1
cat "$W/conn_loop.txt"; echo "publish batch failures: $(cat "$W/pub.txt" 2>/dev/null | wc -l)"
grep -a -E "^===|WARN|ERROR|FATAL" "$W/node1/lavinmq.log" | grep -a -v -E "mqtt.client|amqp.client|connection_factory" | cut -c1-190 | head -20
etcdctl --endpoints=127.0.0.1:2379 get --prefix lavinmq/leader
"$M" consume amqp://test:test@127.0.0.1 p 2 "$W/ids.txt"
"$A/clean.sh"
