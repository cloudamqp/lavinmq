#!/bin/bash
# scenario.sh <name> <confirm|tx> <pub_seconds> <fault command...>
# Runs the publisher for pub_seconds against all nodes while the fault command runs,
# then drains the queue and diffs confirmed vs consumed ids. Output in $OUTROOT/<name>.
D=$(cd $(dirname $0); pwd); BIN=${BIN:-/home/user/lavinmq/bin}
NAME=$1; MODE=$2; SECS=$3; shift 3
O=${OUTROOT:-/tmp/lmqf/out}/$NAME; rm -rf $O; mkdir -p $O
NODES=${NODES:-3}
U=$(for n in $(seq 1 $NODES); do echo -n "amqp://t:t@127.0.0.$n "; done)
export DQ=${DQ:-$NAME}
snap() { for n in $(seq 1 $NODES); do echo "n$n changes=$($D/cluster.sh metric $n lavinmq_raft_leader_changes_seen_total) term=$($D/cluster.sh metric $n lavinmq_raft_term)"; done; }
snap > $O/metrics.before
RATE=${RATE:-3000} $BIN/dtool publish $O/pub $SECS $MODE $U > $O/pub.out 2>&1 &
PUB=$!
sleep 2
"$@" $O
wait $PUB
snap > $O/metrics.after
L=; for i in $(seq 1 300); do L=$($D/cluster.sh leader); [ -n "$L" ] && break; sleep 0.2; done
[ -z "$L" ] && L=1
$BIN/dtool consume $O/consumed amqp://t:t@127.0.0.$L > $O/consume.out 2>&1
{
  echo "== $NAME"
  grep '^published_attempted' $O/pub.out
  $D/diff.sh $O/pub $O/consumed
  echo "downtimes(s): $(grep -o 'downtime=[0-9.]*' $O/pub.events | cut -d= -f2 | sort -n | tr '\n' ' ')"
  [ -f $O/pub.progress ] && echo "confirm gaps >0.5s: $($D/gaps.sh $O/pub.progress 0.5)"
  echo "metrics before:"; cat $O/metrics.before; echo "metrics after:"; cat $O/metrics.after
} | tee $O/summary
