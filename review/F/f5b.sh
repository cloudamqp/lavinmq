#!/bin/bash
# f5b.sh <delay_ms> [observe_s]: set the .raft_state fsync delay on all nodes (slowfsync.c,
# nodes must run with SLOWFSYNC=1), kill -9 the leader, restart it after 1s, then report how
# long until some leader holds leadership >= 10s, and the elections meanwhile.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; MS=$1; OBS=${2:-120}
for n in 1 2 3; do echo 0 > /tmp/lmqf-tools/fsync_n$n; done
for i in $(seq 1 600); do l=$($C leader); [ -n "$l" ] && [ "$($C isr $l)" = 3 ] && break; sleep 0.2; done
for n in 1 2 3; do echo $MS > /tmp/lmqf-tools/fsync_n$n; done
L=$($C leader); t0term=$($C metric $L lavinmq_raft_term)
start=$(date +%s.%N); $C kill $L; sleep 1; SLOWFSYNC=1 $C start $L
stable_since=; cur=; result=
while [ $(echo "$(date +%s.%N) - $start < $OBS" | bc) = 1 ]; do
  l=$($C leader)
  if [ -n "$l" ] && [ "$l" = "$cur" ]; then
    [ $(echo "$(date +%s.%N) - $stable_since >= 10" | bc) = 1 ] && { result=$(echo "$stable_since - $start" | bc | cut -c1-6); break; }
  else cur=$l; stable_since=$(date +%s.%N); fi
  sleep 0.1
done
t1term=$(for n in 1 2 3; do $C metric $n lavinmq_raft_term; done | sort -n | tail -1)
saves=$(for n in 1 2 3; do echo -n "n$n:$($C metric $n lavinmq_raft_storage_save_duration_seconds_count) "; done)
echo "fsync_delay=${MS}ms ${EXTRA_CFG:+[$EXTRA_CFG] }leader kill -> stable leader after: ${result:-NOT WITHIN ${OBS}s}; elections: $((t1term - t0term)); save counts $saves"
for n in 1 2 3; do echo 0 > /tmp/lmqf-tools/fsync_n$n; done
