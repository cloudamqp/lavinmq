#!/bin/bash
# single.sh <from> <to>: CloudAMQP single-node plan (clustering enabled, 1-member etcd), upgrade in place under load.
set -u
H=$(cd "$(dirname "$0")" && pwd); export B=/tmp/bt; C="$H/ctl.sh"; CTL=/home/user/lavinmq/bin/lavinmqctl
R=$B/runs/single-$1-$2; rm -rf "$R"; mkdir -p "$R"
$C wipe >/dev/null 2>&1; $C etcd_start 1 || exit 1
$C start 1 "$1"
for _ in $(seq 1 120); do $CTL --control-unix-path=$B/ctl1.sock add_user t t >/dev/null 2>&1 && break; sleep 0.5; done
$CTL --control-unix-path=$B/ctl1.sock set_permissions -p / t '.*' '.*' '.*' >/dev/null
$B/loadgen pub amqp://t:t@127.0.0.1 "$R/pub.txt" 50 20 2>"$R/pub.err" & P=$!
$B/loadgen con amqp://t:t@127.0.0.1 "$R/con.txt" 2>"$R/con.err" & CO=$!
sleep 15
t0=$(date +%s.%N); $C stop 1; $C start 1 "$2"; $C wait_serving 1; t1=$(date +%s.%N)
echo "restart+serving took $(echo "$t1 - $t0" | bc)s; leader=$($C leader) isr=$($C isr)" | tee "$R/steps.log"
sleep 15; kill $P; sleep 3; kill $CO; sleep 1
$B/loadgen drain amqp://t:t@127.0.0.1 "$R/drain.txt" 2>/dev/null
"$H/verify.sh" "$R" | tee "$R/verify.txt"
tr -d '\000' <"$B/n1.log" | grep -E 'WARN|ERROR|FATAL' | grep -v -i 'mmap\|sysctl\|limits should\|release mode' | cut -c1-200
