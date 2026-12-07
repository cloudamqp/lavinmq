#!/bin/bash
# scenario.sh NAME FAULT_CMD HEAL_CMD [fault_at=5] [heal_at=15] [total=25]
D=$(cd $(dirname $0); pwd)
BASE=${BASE:-/tmp/claude-0/s/805884865921/scratchpad/g}
name=$1; fault=$2; heal=$3; fa=${4:-5}; ha=${5:-15}; tot=${6:-25}
out=$BASE/$name; rm -f $out*
$D/confirm_pub $out $tot 2> $out.pub.err &
pp=$!
sleep $fa; echo "$(date +%T.%N) fault: $fault"; eval "$fault"
sleep $((ha-fa)); echo "$(date +%T.%N) heal: $heal"; eval "$heal"
wait $pp
tail -1 $out.pub.err
sleep 3
$D/cluster.sh leader | cut -c1-120
$D/verify.sh $out
