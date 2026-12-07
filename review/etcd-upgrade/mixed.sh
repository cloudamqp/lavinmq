#!/bin/bash
# mixed.sh <name> <leader-ver> <follower-ver> [soak-seconds]
# Node 1 runs <leader-ver> and is made leader, nodes 2,3 run <follower-ver>.
# Probes client protocols through follower node 2 (and the leader), checks what the
# leader sees (peer address, TLS), then soaks under confirm load via all nodes.
set -u
H=$(cd "$(dirname "$0")" && pwd)
NAME=$1 LV=$2 FV=$3 SOAK=${4:-60}
export B=/tmp/bt
R=$B/runs/$NAME; rm -rf "$R"; mkdir -p "$R"
C="$H/ctl.sh"; CTL=/home/user/lavinmq/bin/lavinmqctl
log() { echo "$(date +%T.%3N) $*" | tee -a "$R/steps.log"; }

$C wipe >/dev/null 2>&1
$C etcd_start 3 || exit 1
if [ "${ALT_PORTS:-}" = 1 ]; then # leader listens on other client ports than followers
  $C conf 1
  sed -i -e '/^\[amqp\]/,/^\[/ s/^port = 5672/port = 5682/; /^\[amqp\]/,/^\[/ s/^tls_port = 5671/tls_port = 5681/' \
    -e '/^\[mqtt\]/,/^\[/ s/^port = 1883/port = 1893/; /^\[mqtt\]/,/^\[/ s/^tls_port = 8883/tls_port = 8893/' \
    -e '/^\[mgmt\]/,/^\[/ s/^port = 15672/port = 15682/; /^\[mgmt\]/,/^\[/ s/^tls_port = 15671/tls_port = 15681/' $B/n1.ini
fi
$C start 1 "$LV"
for _ in $(seq 1 120); do $CTL --control-unix-path=$B/ctl1.sock add_user t t >/dev/null 2>&1 && break; sleep 0.5; done
$CTL --control-unix-path=$B/ctl1.sock set_user_tags t administrator >/dev/null
$CTL --control-unix-path=$B/ctl1.sock set_permissions -p / t '.*' '.*' '.*' >/dev/null
$C start 2 "$FV"; $C start 3 "$FV"
$C wait_isr 3 || log "WARN ISR not full"
log "cluster: $($C status | tr '\n' ' ')"

LP=15672; [ "${ALT_PORTS:-}" = 1 ] && LP=15682
conns() { curl -s -u t:t http://127.0.0.1:$LP/api/connections; }
probe() { # label args...
  local out; out=$(HOLD=3 python3 "$H/probe.py" "$@" 2>&1 &
    sleep 1.5; conns >"$R/.conns"; wait)
  local nm; nm=$(echo "$out" | awk '{print $2}')
  local seen; seen=$(python3 -c '
import json,sys
cs=json.load(open(sys.argv[1])); nm=sys.argv[2]
for c in cs:
  cp=c.get("client_properties") or {}
  if nm in (c.get("name",""), cp.get("connection_name",""), c.get("client_id","")) or nm in json.dumps(c):
    print("leader sees peer=%s:%s ssl=%s proto=%s" % (c.get("peer_host"), c.get("peer_port"), c.get("ssl"), c.get("protocol"))); break
else: print("not seen on leader")' "$R/.conns" "$nm" 2>&1)
  printf '%-34s %s | %s\n' "$*" "$(echo "$out" | head -1 | cut -c1-90)" "$seen" | tee -a "$R/probes.txt"
}
NODES="2 1"; [ "${ALT_PORTS:-}" = 1 ] && NODES=2
for node in $NODES; do
  echo "--- via node $node ($(cat $B/n$node.ver))" | tee -a "$R/probes.txt"
  probe amqp tcp 127.0.0.$node 5672
  probe amqp tls 127.0.0.$node 5671
  probe amqp unix $B/amqp$node.sock
  probe amqp unix $B/amqp$node.sock --proxy 203.0.113.7
  probe mqtt tcp 127.0.0.$node 1883
  probe mqtt tls 127.0.0.$node 8883
  probe mqtt unix $B/mqtt$node.sock --proxy 203.0.113.8
  for u in http://127.0.0.$node:15672 https://127.0.0.$node:15671; do
    printf '%-34s %s\n' "http $u" "$(curl -sk -m 5 -u t:t -o /dev/null -w '%{http_code}' $u/api/overview)" | tee -a "$R/probes.txt"
  done
  printf '%-34s %s\n' "http unix" "$(curl -s -m 5 -u t:t --unix-socket $B/http$node.sock -o /dev/null -w '%{http_code}' http://x/api/overview)" | tee -a "$R/probes.txt"
done

# soak: confirm load through all nodes, AMQPS via follower 3 for the consumer
URIS=amqp://t:t@127.0.0.1,amqp://t:t@127.0.0.2,amqp://t:t@127.0.0.3
$B/loadgen pub $URIS "$R/pub.txt" 50 20 2>"$R/pub.err" & P=$!
$B/loadgen con "amqps://t:t@127.0.0.3?verify=none" "$R/con.txt" 2>"$R/con.err" & CO=$!
sleep "$SOAK"
log "after soak: $($C status | head -1)"
kill $P; sleep 3; kill $CO; sleep 1
$B/loadgen drain amqp://t:t@127.0.0.1 "$R/drain.txt" 2>>"$R/drain.err"
"$H/verify.sh" "$R" | tee "$R/verify.txt"
grep -c connected "$R/pub.err" "$R/con.err" | tee -a "$R/verify.txt"
for n in 1 2 3; do tr -d '\000' <"$B/n$n.log" >"$R/n$n.log"; done
