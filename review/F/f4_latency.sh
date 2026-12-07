#!/bin/bash
# f4_latency.sh <one-way delay ms> <observe secs> [port]: every node-to-node connection on
# PORT (default raft 5680) goes through a delay proxy; restart all nodes so connections use
# it, then observe leadership stability and confirm gaps under load.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; N=$D/net.sh
MS=$1; SECS=$2; PORT=${3:-5680}; NAME=f4_lat_${PORT}_${MS}ms; O=/tmp/lmqf/out/$NAME; rm -rf $O; mkdir -p $O
$N init; $N heal
for a in 1 2 3; do for b in 1 2 3; do [ $a != $b ] && $N delay $a $b $PORT $MS; done; done
$C stopall; sleep 1; $C start
for i in $(seq 1 300); do [ -n "$($C leader)" ] && break; sleep 0.2; done
echo "first leader after $((i/5))s: $($C leader)" | tee $O/summary
$D/watch_leader.sh $O/leaders.log & W=$!
t0=$(for n in 1 2 3; do $C metric $n lavinmq_raft_term; done | sort -n | tail -1)
DQ=$NAME RATE=1000 STALL=3 /home/user/lavinmq/bin/dtool publish $O/pub $SECS confirm amqp://t:t@127.0.0.1 amqp://t:t@127.0.0.2 amqp://t:t@127.0.0.3 > $O/pub.out 2>&1
kill $W
t1=$(for n in 1 2 3; do $C metric $n lavinmq_raft_term; done | sort -n | tail -1)
noleader=$(awk -v end=$(date +%s) 'NR>1 {if (pl=="-") s+=$1-pt} {pl=$2; pt=$1} END {if (pl=="-") s+=end-pt; printf "%.1f", s}' $O/leaders.log)
{ echo "delay=${MS}ms one-way on port $PORT, observed ${SECS}s: terms $t0 -> $t1 ($((t1-t0)) elections), leaderless ${noleader}s"
  grep '^published' $O/pub.out
  echo "confirm gaps >0.5s: $($D/gaps.sh $O/pub.progress 0.5)"; } | tee -a $O/summary
$N heal; $C stopall; sleep 1; $C start
for i in $(seq 1 300); do [ -n "$($C leader)" ] && break; sleep 0.2; done
