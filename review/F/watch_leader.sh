#!/bin/bash
# watch_leader.sh <outfile>: samples every 100ms, logs "ts leader term" whenever the
# (leader, max term) pair changes, until killed.
D=$(cd $(dirname $0); pwd); NODES=${NODES:-3}
prev=
while true; do
  l=$($D/cluster.sh leader); t=0
  for n in $(seq 1 $NODES); do x=$($D/cluster.sh metric $n lavinmq_raft_term); [ -n "$x" ] && [ "$x" -gt "$t" ] && t=$x; done
  cur="${l:--} $t"
  [ "$cur" != "$prev" ] && echo "$(date +%s.%N | cut -c1-14) $cur" >> $1 && prev=$cur
  sleep 0.1
done
