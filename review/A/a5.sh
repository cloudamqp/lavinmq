#!/bin/bash
# A5: 1-node etcd cluster (CloudAMQP single node), etcd outage while clients
# publish with confirms and connect through nginx. The node runs under a
# systemd-like supervisor: restarted 5 s after a non-zero exit.
#   a5.sh <lavinmq-bin> <action> <secs> [total-secs]
#   action: sigstop (etcd hangs) | kill (etcd down, restarted after <secs>)
set -u
BIN=$(readlink -f "$1"); ACTION=$2; SECS=$3; TOTAL=${4:-60}
A=$(cd "$(dirname "$0")" && pwd)
S=/tmp/claude-0/s/533380598221/scratchpad
export W=$S/a5-$(basename "$(dirname "$(dirname "$BIN")")")-$ACTION-$SECS
M=$S/msgcheck
"$A/clean.sh"; rm -rf "$W"; mkdir -p "$W"
"$A/cluster.sh" etcd 1; sleep 2
"$A/cluster.sh" conf etcd 1 1
d=$W/node1
# supervisor: like Restart=on-failure RestartSec=5
( while true; do
    echo "=== start $(date +%T.%N | cut -c1-12)" >> "$d/lavinmq.log"
    "$BIN" -c "$d/lavinmq.ini" >> "$d/lavinmq.log" 2>&1 & echo $! > "$d/pid"; wait $!; rc=$?
    echo "=== exit rc=$rc at $(date +%T.%N | cut -c1-12)" >> "$d/lavinmq.log"
    [ -f "$W/stop" ] && break
    [ $rc = 0 ] && break
    sleep 5
  done ) > /dev/null 2>&1 &
"$A/cluster.sh" nginx 1 > /dev/null 2>&1
for i in $(seq 1 60); do curl -sf -u guest:guest 127.0.0.1:15672/api/whoami > /dev/null && break; sleep 0.5; done
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/users/test -d '{"password":"test","tags":"administrator"}'
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/permissions/%2f/test -d '{"configure":".*","read":".*","write":".*"}'
T0=$(date +%s)
python3 "$A/conn_loop.py" "$TOTAL" amqp 1 > "$W/conn_loop.txt" 2>&1 &
( while [ $(( $(date +%s) - T0 )) -lt "$TOTAL" ]; do
    timeout 20 "$M" publish amqp://test:test@127.0.0.1 p 2 100 "$W/ids.txt" > /dev/null 2>&1 || { echo "$(( $(date +%s) - T0 ))s publish batch failed" >> "$W/pub.txt"; sleep 0.5; }
  done ) &
PUB=$!
sleep 8
echo "t+$(( $(date +%s) - T0 ))s etcd $ACTION for ${SECS}s" | tee "$W/actions.txt"
EP=$(cat "$W/etcd1/pid")
if [ "$ACTION" = sigstop ]; then
  kill -STOP "$EP"; sleep "$SECS"; kill -CONT "$EP"
else
  "$A/cluster.sh" etcd-stop 1; sleep "$SECS"; "$A/cluster.sh" etcd 1
fi
echo "t+$(( $(date +%s) - T0 ))s etcd back" | tee -a "$W/actions.txt"
wait $PUB
sleep 1
for i in $(seq 1 60); do curl -sf -u guest:guest 127.0.0.1:15672/api/whoami > /dev/null && break; sleep 1; done
echo "--- conn_loop (via nginx, t from start)"; cat "$W/conn_loop.txt"
echo "--- publisher batch failures: $(wc -l < "$W/pub.txt" 2>/dev/null || echo 0)"; head -3 "$W/pub.txt" 2>/dev/null
echo "--- node log (key lines)"
grep -a -E "^===|WARN|ERROR|FATAL|lease|Lease|Lost|follow|leader" "$d/lavinmq.log" | grep -a -v -E "mqtt.client|amqp.client|connection_factory|Unhandled exception in spawn\(name: Forward" | cut -c1-190 | uniq -c | head -40
echo "--- durability"
"$M" consume amqp://test:test@127.0.0.1 p 2 "$W/ids.txt"
touch "$W/stop"; "$A/clean.sh"
