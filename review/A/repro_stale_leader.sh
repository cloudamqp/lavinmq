#!/bin/bash
# Repro: a raft node that loses its leader and quorum keeps reporting the old
# leader (raft_has_leader=1, cluster_status "Leader: ...") and keeps forwarding
# client connections to it, which fail at once, instead of holding them in the
# listen backlog. docs/monitoring.md says to alert on raft_has_leader == 0.
#   repro_stale_leader.sh <lavinmq-bin> <signal: TERM|KILL>
set -u
BIN=$(readlink -f "$1"); SIG=${2:-KILL}
A=$(cd "$(dirname "$0")" && pwd); S=/tmp/claude-0/s/533380598221/scratchpad
export W=$S/repro-stale-$SIG
"$A/clean.sh"; rm -rf "$W"
for n in 1 2 3; do "$A/cluster.sh" conf raft $n 3; "$A/cluster.sh" start "$BIN" $n; done
for i in $(seq 1 60); do curl -sf -m1 -u guest:guest 127.0.0.1:15672/api/whoami > /dev/null && break; sleep 0.5; done
sleep 3
CTL="$(dirname "$BIN")/lavinmqctl --control-unix-path=$W/node1/ctl.sock"
L=$($CTL cluster_status | sed -n 1p | awk '{print $2}' | cut -d: -f1)
echo "leader: $L"
# keep node1 as the survivor: if it leads, move leadership away first
if [ "$L" = 127.0.0.1 ]; then
  $CTL --uri=http://guest:guest@127.0.0.1:15672 transfer_leadership --target 127.0.0.2:5680 --wait > /dev/null; sleep 2; L=127.0.0.2
fi
OTHER=$(echo 2 3 | tr ' ' '\n' | grep -v -x "${L##*.}")
echo "stopping leader node${L##*.} and node$OTHER with SIG$SIG at once"
"$A/cluster.sh" stop "${L##*.}" "$SIG" & "$A/cluster.sh" stop "$OTHER" "$SIG"; wait
for t in 2 5 10 20; do
  sleep $(( t - ${prev:-0} )); prev=$t
  st=$($CTL cluster_status 2>&1 | sed -n 1p)
  hl=$(curl -s -m2 http://127.0.0.1:15692/metrics | grep -E '^(lavinmq_)?raft_has_leader' | awk '{print $2}')
  http=$(curl -s -m 3 -u guest:guest -o /dev/null -w '%{http_code} in %{time_total}s' http://127.0.0.1:15672/api/overview)
  echo "t+${t}s survivor node1: cluster_status='$st' raft_has_leader=$hl GET /api/overview: $http"
done
grep -a -E "No leader|Leader:|Forwarding" "$W/node1/lavinmq.log" | tail -4 | cut -c1-200
"$A/clean.sh"
