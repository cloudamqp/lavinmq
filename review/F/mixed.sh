#!/bin/bash
# mixed.sh <name> <secs> <fault command...>: AMQP tx.commit publisher (queue <name>_tx) and
# MQTT QoS1 publisher (x-mqtt-topic exchange mqx -> queue mqd) during a fault loop, then diff both.
D=$(cd $(dirname $0); pwd); BIN=/home/user/lavinmq/bin
NAME=$1; SECS=$2; shift 2
O=/tmp/lmqf/out/$NAME; rm -rf $O; mkdir -p $O
U="amqp://t:t@127.0.0.1 amqp://t:t@127.0.0.2 amqp://t:t@127.0.0.3"
DQ=${NAME}_tx RATE=0 $BIN/dtool publish $O/tx $SECS tx $U > $O/tx.out 2>&1 &
P1=$!
RATE=1000 $BIN/mqttpub $O/mq $SECS 127.0.0.1 127.0.0.2 127.0.0.3 > $O/mq.out 2>&1 &
P2=$!
sleep 2
"$@" $O
wait $P1 $P2
L=; for i in $(seq 1 300); do L=$($D/cluster.sh leader); [ -n "$L" ] && break; sleep 0.2; done
DQ=${NAME}_tx $BIN/dtool consume $O/tx.consumed amqp://t:t@127.0.0.$L > /dev/null 2>&1
DQ=mqd $BIN/dtool consume $O/mq.consumed amqp://t:t@127.0.0.$L > /dev/null 2>&1
{
  echo "== $NAME tx"; grep '^published' $O/tx.out; $D/diff.sh $O/tx $O/tx.consumed
  echo "tx downtimes: $(grep -o 'downtime=[0-9.]*' $O/tx.events | cut -d= -f2 | sort -n | tr '\n' ' ')"
  echo "== $NAME mqtt"; grep '^published' $O/mq.out; $D/diff.sh $O/mq $O/mq.consumed
  echo "mqtt downtimes: $(grep -o 'downtime=[0-9.]*' $O/mq.events | cut -d= -f2 | sort -n | tr '\n' ' ')"
} | tee $O/summary
