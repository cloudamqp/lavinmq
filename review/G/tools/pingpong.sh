#!/bin/bash
# pingpong.sh COUNT INTERVAL: transfer leadership COUNT times, every INTERVAL s
BASE=${BASE:-/tmp/claude-0/s/805884865921/scratchpad/g}
for k in $(seq $1); do
  l=$(curl -s -m1 --unix-socket $BASE/ctl1.sock http://x/api/cluster | grep -o '"leader":"127.0.0.[0-9]' | cut -d'"' -f4)
  r=$(curl -s -m3 -u test:test -X POST -H 'content-type: application/json' -d '{}' http://$l:15672/api/cluster/transfer-leadership -w ' %{http_code}')
  echo "$(date +%T.%N) from $l: $r"
  sleep $2
done
