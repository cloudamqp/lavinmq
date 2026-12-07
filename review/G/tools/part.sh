#!/bin/bash
# part.sh on|off IP PORT  — drop TCP to/from IP on PORT (both directions)
op=$1; ip=$2; port=$3
a=$([ $op = on ] && echo -I || echo -D)
for dir in -s -d; do for p in --dport --sport; do
  iptables $a INPUT -p tcp $dir $ip $p $port -j DROP
done; done
