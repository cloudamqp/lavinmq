#!/bin/bash
# Loopback network faults between nodes (node N runs as uid 100N on 127.0.0.N).
# A conntrack mark records which node uids touched a connection; a drop rule on
# a mark with both bits set cuts all connections between those two nodes on
# the given ports, in both directions, whoever initiated them.
#   net.sh init                      install mark rules
#   net.sh cut A B PORTS             symmetric partition A<->B on PORTS (e.g. 5680 or 5679,5680)
#   net.sh uncut A B PORTS           remove that cut
#   net.sh oneway A B PORTS          drop only packets sent by A on connections with B
#   net.sh delay A B PORT MS         DNAT A's connections to B:PORT through a delay proxy (MS each way)
#   net.sh heal                      remove all drop/delay rules
#   net.sh clean                     remove everything
D=$(cd $(dirname $0); pwd)
bit() { echo $((1 << ($1 - 1))); }
case $1 in
init)
  iptables -N LMQF 2>/dev/null; iptables -N LMQFD 2>/dev/null
  iptables -C OUTPUT -j LMQF 2>/dev/null || iptables -A OUTPUT -j LMQF
  iptables -F LMQF
  for n in 1 2 3 4 5; do iptables -A LMQF -p tcp -m owner --uid-owner 100$n -j CONNMARK --or-mark $(bit $n); done
  iptables -A LMQF -j LMQFD ;;
cut) m=$(( $(bit $2) | $(bit $3) ))
  iptables -A LMQFD -p tcp -m multiport --ports $4 -m connmark --mark $m/$m -j DROP ;;
uncut) m=$(( $(bit $2) | $(bit $3) ))
  iptables -D LMQFD -p tcp -m multiport --ports $4 -m connmark --mark $m/$m -j DROP ;;
oneway) m=$(( $(bit $2) | $(bit $3) ))
  iptables -A LMQFD -p tcp -m multiport --ports $4 -m owner --uid-owner 100$2 -m connmark --mark $m/$m -j DROP ;;
delay) A=$2 B=$3 P=$4 MS=$5; LP=$((10000 + P + 100 * B + 1000 * A))
  setsid setpriv --reuid=1099 --regid=1099 --clear-groups python3 -I $D/delayproxy.py 127.0.0.$B $LP 127.0.0.$B $P $MS \
    > /tmp/lmqf-tools/delay-$A-$B-$P.log 2>&1 < /dev/null &
  echo $! > /tmp/lmqf-tools/delay-$A-$B-$P.pid; sleep 0.5
  iptables -t nat -N LMQFN 2>/dev/null; iptables -t nat -C OUTPUT -j LMQFN 2>/dev/null || iptables -t nat -A OUTPUT -j LMQFN
  iptables -t nat -A LMQFN -p tcp -m owner --uid-owner 100$A -d 127.0.0.$B --dport $P -j DNAT --to-destination 127.0.0.$B:$LP ;;
heal) iptables -F LMQFD; iptables -t nat -F LMQFN 2>/dev/null
  for f in /tmp/lmqf-tools/delay-*.pid; do [ -f "$f" ] && kill $(cat $f) 2>/dev/null; rm -f $f; done; true ;;
clean) $0 heal; iptables -D OUTPUT -j LMQF; iptables -F LMQF; iptables -X LMQF; iptables -X LMQFD
  iptables -t nat -D OUTPUT -j LMQFN 2>/dev/null; iptables -t nat -X LMQFN 2>/dev/null; true ;;
esac
