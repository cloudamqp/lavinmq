#!/bin/bash
# Rolling upgrade of a CloudAMQP-style 3-node etcd cluster, one node at a time in
# list order (not leader aware), with an "all replicas in sync" check (etcd
# lavinmq/isr has 3 members) before each. Clients: per node a connect loop
# through nginx TLS -> unix socket, and a confirming publisher on the node's
# plain AMQP port (followers forward). Afterwards everything confirmed is
# consumed and diffed.
#   rolling.sh <from-bin> <to-bin> [order, default "1 2 3"]
set -u
FROM=$(readlink -f "$1"); TO=$(readlink -f "$2"); ORDER=${3:-1 2 3}
A=$(cd "$(dirname "$0")" && pwd); S=/tmp/claude-0/s/533380598221/scratchpad
export W=$S/rolling-$(basename "$(dirname "$(dirname "$FROM")")")-to-$(basename "$(dirname "$(dirname "$TO")")")
M=$S/msgcheck; C="$A/cluster.sh"; E="etcdctl --endpoints=127.0.0.1:2379,127.0.0.2:2379,127.0.0.3:2379"
ts() { echo "t+$(( $(date +%s) - T0 ))s"; }
leader() { $E get --prefix lavinmq/leader --sort-by=CREATE --order=ASCEND 2>/dev/null | sed -n 2p | sed 's|tcp://||; s|:5679.*||'; }
"$A/clean.sh"; rm -rf "$W"; mkdir -p "$W"
$C etcd 3; sleep 3
for n in 1 2 3; do $C conf etcd $n 3; $C start "$FROM" $n; sleep 1; done
$C nginx 3 > /dev/null 2>&1
for i in $(seq 1 60); do curl -sf -m1 -u guest:guest 127.0.0.1:15672/api/whoami > /dev/null && break; sleep 0.5; done
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/users/test -d '{"password":"test","tags":"administrator"}'
curl -sf -u guest:guest -XPUT -H content-type:application/json 127.0.0.1:15672/api/permissions/%2f/test -d '{"configure":".*","read":".*","write":".*"}'
sleep 3
T0=$(date +%s); TOTAL=150
python3 "$A/conn_loop.py" $TOTAL amqp 1 2 3 > "$W/conn_amqp.txt" 2>&1 &
python3 "$A/conn_loop.py" $TOTAL mqtt 1 2 3 > "$W/conn_mqtt.txt" 2>&1 &
for n in 1 2 3; do
  ( while [ $(( $(date +%s) - T0 )) -lt $TOTAL ]; do
      timeout 20 "$M" publish amqp://test:test@127.0.0.$n p$n 2 100 "$W/ids$n.txt" > /dev/null 2>&1 || { echo "$(( $(date +%s) - T0 ))s" >> "$W/pubfail$n.txt"; sleep 0.5; }
    done ) &
done
echo "$(ts) leader: $(leader)"
sleep 10
for n in $ORDER; do
  until [ "$($E get lavinmq/isr --print-value-only 2>/dev/null | tr ',' '\n' | grep -c .)" = 3 ]; do sleep 1; done
  echo "$(ts) ISR=3 ok; upgrading node$n (leader is $(leader))"
  $C stop $n > /dev/null; echo "$(ts) node$n stopped; leader now $(leader)"
  $C start "$TO" $n
  until [ "$($E get lavinmq/isr --print-value-only 2>/dev/null | tr ',' '\n' | grep -c .)" = 3 ] && curl -sf -m1 http://127.0.0.$n:15692/metrics > /dev/null; do sleep 1; done
  echo "$(ts) node$n back, ISR=3, leader $(leader)"
  sleep 15
done
wait
echo "--- connect loops (through nginx TLS)"; tail -3 "$W/conn_amqp.txt"; tail -3 "$W/conn_mqtt.txt"
grep -v " ok " "$W/conn_amqp.txt" | grep -v "^node" | head -20
for n in 1 2 3; do echo "publisher via node$n: failed batches $(cat "$W/pubfail$n.txt" 2>/dev/null | wc -l) at $(cat "$W/pubfail$n.txt" 2>/dev/null | tr '\n' ' ')"; done
for n in 1 2 3; do echo -n "verify p$n: "; "$M" consume amqp://test:test@127.0.0.1 p$n 2 "$W/ids$n.txt"; done
for n in 1 2 3; do echo "node$n log: $(grep -a -c -E ' ERROR ' "$W/node$n/lavinmq.log") ERROR, $(grep -a -c FATAL "$W/node$n/lavinmq.log") FATAL"; grep -a -E "ERROR|FATAL|exit rc" "$W/node$n/lavinmq.log" | grep -a -v -E "mqtt.client|amqp.client" | cut -c1-180 | sort | uniq -c | sort -rn | head -5; done
"$A/clean.sh"
