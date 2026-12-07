#!/bin/bash
# Static mixed-version 3-node etcd cluster with LavinMQ's own TLS ports (no nginx):
# node1 (leader, started first) runs <bin1>, node2 <bin2>, node3 <bin3>. Connect
# AMQP/MQTT, TLS and plain, via every node and print what the leader records.
set -u
A=$(cd "$(dirname "$0")" && pwd); S=/tmp/claude-0/s/533380598221/scratchpad
export W=$S/mixed-$4 NATIVE_TLS=1; C="$A/cluster.sh"
"$A/clean.sh"; rm -rf "$W"; $C etcd 3; sleep 3
B=("" "$1" "$2" "$3")
for n in 1 2 3; do $C conf etcd $n 3; $C start "$(readlink -f "${B[$n]}")" $n; sleep 1.5; done
for i in $(seq 1 60); do curl -sf -m1 -u guest:guest 127.0.0.1:15672/api/whoami > /dev/null && break; sleep 0.5; done
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/users/test -d '{"password":"test","tags":"administrator"}'
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/permissions/%2f/test -d '{"configure":".*","read":".*","write":".*"}'
sleep 3
echo "leader: $(etcdctl --endpoints=127.0.0.1:2379 get --prefix lavinmq/leader --sort-by=CREATE | sed -n 2p)"
echo "-- TLS ports"; TAG=$4t python3 "$A/a3_check.py" 3 1 | grep -E "FAIL|peer_host"
echo "-- plain ports"; PLAIN=1 TAG=$4p python3 "$A/a3_check.py" 3 1 | grep -E "FAIL|peer_host"
for n in 2 3; do grep -a -E "WARN|ERROR" "$W/node$n/lavinmq.log" | grep -a -v -E "mqtt.client|amqp.client" | cut -c1-170 | sort | uniq | head -3; done
grep -a -E "WARN|ERROR" "$W/node1/lavinmq.log" | grep -a -v -E "mqtt.client|amqp.client|Stopping" | cut -c1-170 | head -5
"$A/clean.sh"
