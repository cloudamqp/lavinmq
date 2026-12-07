#!/bin/bash
# What old versions / backend=etcd do with a non-numeric lavinmq/isr tombstone
# (candidate guard: the first raft leader after a migration overwrites the etcd ISR with it).
. $(dirname $0)/lib.sh
for B in $BIN_2123 $BIN_2113 $BIN_NEW; do
  cleanup_all; etcd_start 1
  node_init 1; node_conf 1 etcd 1; mkdir -p $C/n1; echo '{}' >/dev/null
  # broker data so it is not a fresh node
  node_start 1 $B; wait_amqp 1 >/dev/null; node_stop 1
  ectl get lavinmq/isr --print-value-only >/dev/null
  etcdctl --endpoints=127.0.0.1:2379 put lavinmq/isr "migrated-to-raft" >/dev/null
  node_start 1 $B; sleep 8
  echo "$B: alive=$(alive 1 && echo y || echo n) amqp=$(python3 -c "import pika;pika.BlockingConnection(pika.ConnectionParameters('127.0.0.1',socket_timeout=2,connection_attempts=1)).close();print('up')" 2>/dev/null || echo down)"
  awk '/^=== start/{b=""} {b=b"\n"$0} END{print b}' $C/logs/n1.log | grep -E "FATAL|ERROR|Unhandled|ArgumentError|Invalid|ISR" | sed -E 's/^[0-9T:.-]+Z +//' | head -4
  node_kill 1
done
