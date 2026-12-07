# fresh 3-node cluster with prefill; sets LEADER (last octet)
fresh3() {
  killall_nodes; rm -rf $S/d1 $S/d2 $S/d3 $S/d4 $S/d*.new $S/log*.log $S/events.log
  for n in 1 2 3; do start $n; done
  l=$(wait_leader 1) || { echo "no leader"; return 1; }
  LEADER=${l%%:*}; LEADER=${LEADER##*.}
  echo "$(ts) leader=$l" | tee -a $S/events.log
  mkuser $LEADER
  for n in 1 2 3; do wait_isr $LEADER 127.0.0.$n || echo "node $n not in isr"; done
}
# prefill MB of data into queue 'fill' via lavinmqperf
prefill() {
  local mb=$1; local n=$((mb * 1024 / 16))
  $ROOT/bin/lavinmqperf throughput --uri=amqp://test:test@127.0.0.$LEADER -x 2 -y 0 -s 16384 -C $n -u fill -p -c 1000 -q -j > /dev/null 2>&1 || true
  api $LEADER /api/queues/%2f/fill | python3 -c 'import json,sys;d=json.load(sys.stdin);print("fill messages",d.get("messages"))'
}
