#!/bin/bash
# g.sh <load> <secs>: one measurement round against the running deployment (BACKEND=none|raft|etcd,
# NODES). Loads: idle | ddsus (sustained overwriting dd) | dd6g (one 6 GB dd at t+5s) |
# backlog (broker writes 2.5 GB of 1 MB persistent msgs, no consumer) |
# slowF / slowL (one follower / the leader in a blkio cgroup throttled to 30 write IOPS, 4 MB/s,
# with a direct-IO dd inside it: its fsyncs take 1.4-1.9 s, the other nodes' disks are healthy).
# Measures: confirm progress gaps (publisher RATE 1000 + a consumer), AMQP basic.qos ping on a
# heartbeat-10 connection, HTTP /api/overview latency on node 1, leader timeline.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; BIN=/home/user/lavinmq/bin
LOAD=$1; SECS=$2; NODES=${NODES:-3}; NAME=g_${BACKEND}_$LOAD${FAULT:+_fault}; O=/tmp/lmqf/out/$NAME; rm -rf $O; mkdir -p $O
U=$(for n in $(seq 1 $NODES); do echo -n "amqp://t:t@127.0.0.$n "; done)
L=$($C leader); [ -z "$L" ] && L=1
logl0=$(cat /tmp/lmqf/n*/log | grep -c 'Heartbeat timeout')
lost0=$(cat /tmp/lmqf/n*/log | grep -c 'Lost leadership\|Stepping down')
[ "$BACKEND" != none ] && { $D/watch_leader.sh $O/leaders.log & W=$!; }
DQ=$NAME RATE=1000 STALL=5 $BIN/dtool publish $O/pub $SECS confirm $U > $O/pub.out 2>&1 & P=$!
$BIN/lavinmqperf throughput --uri=amqp://t:t@127.0.0.$L -x 0 -y 1 -u $NAME -z $SECS -q > $O/consumer.out 2>&1 &
HB=10 $BIN/dtool ping $O/ping $SECS $U > /dev/null 2>&1 &
( end=$((SECONDS + SECS)); while [ $SECONDS -lt $end ]; do
    r=$(curl -s -o /dev/null -m 60 -w '%{http_code} %{time_total}' -u t:t http://127.0.0.1:15672/api/overview)
    echo "$(date +%s.%N | cut -c1-14) $r" >> $O/http; sleep 0.5; done ) &
sleep 3
CG=/sys/fs/cgroup/blkio/slownode
# optional fault loop during the load (e.g. FAULT="f1_loop_v2.sh fkill 6"), started a bit after it
[ -n "$FAULT" ] && { (sleep 8; exec $D/$FAULT $O) > $O/fault.out 2>&1 & FP=$!; }
case $LOAD in
  idle) ;;
  ddsus) end=$((SECONDS + SECS - 10)); while [ $SECONDS -lt $end ]; do dd if=/dev/zero of=/tmp/lmqf/big bs=1M count=4000 conv=notrunc status=none; done; rm -f /tmp/lmqf/big ;;
  dd6g) sleep 2; dd if=/dev/zero of=/tmp/lmqf/big bs=1M count=6000 status=none; echo "dd6g done at $(date +%s)" > $O/load.out ;;
  backlog) $BIN/lavinmqperf throughput --uri=amqp://t:t@127.0.0.$L -x 4 -y 0 -s 1048576 -p -c 50 -u backlog -C 2500 -q > $O/load.out 2>&1 ;;
  slowF|slowL)
    if [ $LOAD = slowL ]; then S=$L; else S=$(seq 1 $NODES | grep -vx $L | head -1); fi
    mkdir -p $CG; echo "254:0 30" > $CG/blkio.throttle.write_iops_device; echo "254:0 4194304" > $CG/blkio.throttle.write_bps_device
    echo $($C pid $S) > $CG/cgroup.procs; for t in $(ls /proc/$($C pid $S)/task); do echo $t > $CG/tasks 2>/dev/null; done
    # the co-located etcd member shares that disk too
    if [ "$BACKEND" = etcd ]; then ep=$(cat /tmp/lmqf/etcd$S/pid); echo $ep > $CG/cgroup.procs; for t in $(ls /proc/$ep/task); do echo $t > $CG/tasks 2>/dev/null; done; fi
    echo "slow node: $S (leader at start: $L)${ep:+, its etcd member throttled too}" > $O/load.out
    end=$((SECONDS + SECS - 10))
    sh -c "echo \$\$ > $CG/cgroup.procs; while [ \$(date +%s) -lt $(( $(date +%s) + SECS - 10 )) ]; do dd if=/dev/zero of=/tmp/lmqf/n$S/direct bs=1M count=200 oflag=direct status=none; done; rm -f /tmp/lmqf/n$S/direct" ;;
esac
wait $P; sleep 1
[ -n "$FP" ] && { pkill -P $FP 2>/dev/null; kill $FP 2>/dev/null; }
[ -n "$W" ] && kill $W
[ -n "$S" ] && { for t in $(cat $CG/tasks); do echo $t > /sys/fs/cgroup/blkio/tasks 2>/dev/null; done; }
[ $LOAD = backlog ] && curl -s -o /dev/null -u t:t -XDELETE http://127.0.0.$($C leader):15672/api/queues/%2f/backlog
rm -f /tmp/lmqf/big
pct() { sort -n | awk '{a[NR]=$1} END {if (NR==0) {print "n/a"; exit}; i=int(NR*0.5)+1; if (i>NR) i=NR; j=int(NR*0.99)+1; if (j>NR) j=NR; printf "p50=%.2f p99=%.2f max=%.2f", a[i], a[j], a[NR]}'; }
{
  echo "== $NAME ${SECS}s $(cat $O/load.out 2>/dev/null | tail -1)"
  echo "confirms: $(grep -o 'confirmed=[0-9]*' $O/pub.out | head -1); gaps between confirm progress (s): $(awk 'NR>1 {print $1-p} {p=$1}' $O/pub.progress | pct); >1s: $(awk 'NR>1 && $1-p>1 {n++} {p=$1} END {print n+0}' $O/pub.progress), >5s: $(awk 'NR>1 && $1-p>5 {n++} {p=$1} END {print n+0}' $O/pub.progress)"
  echo "amqp ping (s): $(awk '$2 !~ /error/ {print $2}' $O/ping | pct) errors=$(grep -c error $O/ping)"
  echo "http /api/overview (s): $(awk '{print $3}' $O/http | pct) non-200=$(awk '$2!=200' $O/http | wc -l)"
  echo "leader step-downs in node logs: $(( $(cat /tmp/lmqf/n*/log | grep -c 'Lost leadership\|Stepping down') - lost0 ))"
  echo "server 'Heartbeat timeout' closes: $(( $(cat /tmp/lmqf/n*/log | grep -c 'Heartbeat timeout') - logl0 ))"
  [ "$BACKEND" != none ] && echo "leader timeline: $(awk '{print $2}' $O/leaders.log | tr '\n' ' ') leaderless_s(polled; for etcd = etcd key unreadable within 1s, not necessarily leaderless)=$(awk -v end=$(date +%s) 'NR>1 {if (pl=="-") s+=$1-pt} {pl=$2; pt=$1} END {if (pl=="-") s+=end-pt; printf "%.1f", s}' $O/leaders.log)"
} | tee $O/summary
