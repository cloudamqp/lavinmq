#!/bin/bash
# E8 baseline: same measurement on v2.12.0 with the etcd backend (pre-existing behaviour?).
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
LMQ=${LMQ_OLD:-/tmp/claude-0/s/498641313763/scratchpad/v2120/bin/lavinmq}
MB=${MB:-1024}; OUT=${OUT:-$S/out_e8_etcd_v2120_${MB}mb}; rm -rf $OUT; mkdir -p $OUT
killall_nodes; pkill -f "etcd --name e8"; rm -rf $S/d1 $S/d2 $S/etcd $S/log*.log $S/events.log
nohup etcd --name e8 --data-dir $S/etcd --listen-client-urls http://127.0.0.10:2379 --advertise-client-urls http://127.0.0.10:2379 \
  --listen-peer-urls http://127.0.0.10:2380 --initial-advertise-peer-urls http://127.0.0.10:2380 --initial-cluster e8=http://127.0.0.10:2380 > $S/etcd.log 2>&1 &
sleep 2
startetcd() { local n=$1
  nohup $LMQ --data-dir=$S/d$n --control-unix-path=$S/ctl$n.sock --bind=127.0.0.$n --metrics-http-bind=127.0.0.$n \
    --clustering --clustering-bind=127.0.0.$n --clustering-port=5679 --clustering-advertised-uri=tcp://127.0.0.$n:5679 \
    --clustering-etcd-endpoints=127.0.0.10:2379 >> $S/log$n.log 2>&1 &
  echo $! > $S/pid$n; }
startetcd 1
until api 1 /api/overview >/dev/null 2>&1 && api 1 /api/overview | grep -q version; do sleep 0.5; done
LEADER=1; mkuser 1 >/dev/null
prefill $MB
echo "$(ts) $($LMQ --version) etcd, data: $(du -sh $S/d1 | cut -f1)" | tee $OUT/size.txt
lg_start $OUT amqp://test:test@127.0.0.1
sleep 5
t0=$(date +%s.%N)
startetcd 2
until grep -q "In-sync replicas: \[[0-9]*, [0-9]*\]" $S/log1.log; do sleep 0.2; done
t1=$(date +%s.%N)
sleep 5
lg_stop $OUT >/dev/null
python3 -c "print('start->in_isr %.1fs'%($t1-$t0))" | tee $OUT/timing.txt
grep -E "gap|error" $OUT/loadgen.log | tee $OUT/gaps.txt
grep -hE "Accepted ID|Calculating hashes|File list sent|files requested|Uploaded all|In-sync" $S/log1.log | cut -c12-23,25- | cut -c1-140 | tee $OUT/phases.txt
drain $OUT 1 | tee $OUT/verify.txt
pkill -9 -f "v2120/bin/lavinmq"; pkill -f "etcd --name e8"; rm -rf $S/d1 $S/d2 $S/etcd
