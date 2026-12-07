#!/bin/bash
# roll.sh <name> <from> <to> [kill9-mode]
# 3-node etcd cluster on <from>, continuous confirm load, rolling upgrade 1,2,3 to <to>
# (graceful stop/start, CloudAMQP order, waits for full ISR before each step), verify.
# kill9-mode "leader-mid": kill -9 the current leader right after the 2nd node was stopped.
set -u
H=$(cd "$(dirname "$0")" && pwd)
NAME=$1 FROM=$2 TO=$3 MODE=${4:-}
export B=/tmp/bt
R=$B/runs/$NAME; rm -rf "$R"; mkdir -p "$R"
C="$H/ctl.sh"
CTL=/home/user/lavinmq/bin/lavinmqctl
log() { echo "$(date +%T.%3N) $*" | tee -a "$R/steps.log"; }

$C wipe >/dev/null 2>&1
$C etcd_start 3 || exit 1
OK=1
for n in 1 2 3; do $C start $n "$FROM"; done
for _ in $(seq 1 120); do
  for n in 1 2 3; do $CTL --control-unix-path=$B/ctl$n.sock add_user t t >/dev/null 2>&1 && OK=$n && break 2; done
  sleep 0.5
done
$CTL --control-unix-path=$B/ctl$OK.sock set_user_tags t administrator >/dev/null
$CTL --control-unix-path=$B/ctl$OK.sock set_permissions -p / t '.*' '.*' '.*' >/dev/null
$C wait_isr 3 || log "WARN initial ISR not full"
log "cluster up on $FROM: $($C status | tr '\n' ' ')"

# leader watcher
( prev=""; while :; do l=$($C leader); i=$($C isr)
  [ "$l|$i" != "$prev" ] && echo "$(date +%T.%3N) leader=$l isr=$i" >>"$R/leader.log"; prev="$l|$i"; sleep 0.3; done ) &
W=$!

URIS=amqp://t:t@127.0.0.1,amqp://t:t@127.0.0.2,amqp://t:t@127.0.0.3
$B/loadgen pub $URIS "$R/pub.txt" 50 20 2>"$R/pub.err" & P=$!
$B/loadgen con $URIS "$R/con.txt" 2>"$R/con.err" & CO=$!
sleep 20

for n in 1 2 3; do
  log "step $n: pre-check ISR"
  $C wait_isr 3 || log "WARN ISR not full after 300s, continuing"
  log "step $n: before stop: $($C status | head -1)"
  if [ "$MODE" = leader-mid ] && [ "$n" = 2 ]; then
    $C stop $n
    sleep 1
    L=$($C leader | sed -E 's|tcp://127.0.0.([0-9]).*|\1|')
    log "step $n: kill -9 leader node $L (node $n is stopped)"
    $C kill9 "$L"
    sleep 3
    log "step $n: after kill: $($C status | head -1)"
    $C start "$L" "$(cat $B/n$L.ver)"
    log "step $n: restarted killed node $L on $(cat $B/n$L.ver)"
  else
    $C stop $n
  fi
  log "step $n: stopped node $n: $($C status | head -1)"
  $C start $n "$TO"
  log "step $n: started node $n on $TO"
  $C wait_isr 3 || log "WARN ISR not full 300s after start of node $n"
  log "step $n: after: $($C status | head -1)"
  sleep 15
done
sleep 20
log "final: $($C status | tr '\n' ' ')"
kill $P; sleep 3; kill $CO; sleep 1
for n in 1 2 3; do $B/loadgen drain amqp://t:t@127.0.0.$n "$R/drain.txt" 2>>"$R/drain.err" && break; done
kill $W
"$H/verify.sh" "$R" | tee "$R/verify.txt"
echo "pub reconnects: $(grep -c 'pub connected' "$R/pub.err"), con reconnects: $(grep -c 'con connected' "$R/con.err")" | tee -a "$R/verify.txt"
echo "leader changes: $(cut -d' ' -f2 "$R/leader.log" | uniq | grep -v 'leader=$' | wc -l) distinct-leader periods" | tee -a "$R/verify.txt"
for n in 1 2 3; do cp "$B/n$n.log" "$R/"; done
