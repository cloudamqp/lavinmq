#!/bin/bash
# f5c.sh <name> <load: dd|pub1mb|idle> <secs>: real write load on the same ext4 filesystem as the
# raft state (no shim). Confirm-tracking publisher + leader timeline; reports raft state save
# latency histogram deltas per node, leader changes and client confirm gaps.
D=$(cd $(dirname $0); pwd); C=$D/cluster.sh; BIN=/home/user/lavinmq/bin
NAME=$1; LOAD=$2; SECS=$3; O=/tmp/lmqf/out/$NAME; rm -rf $O; mkdir -p $O
hist() { for n in 1 2 3; do curl -s -m2 http://127.0.0.$n:15692/metrics | grep '^lavinmq_raft_storage_save_duration_seconds_bucket' | sed "s/^/n$n /"; done; }
terms() { for n in 1 2 3; do $C metric $n lavinmq_raft_term; done | sort -n | tail -1; }
hist > $O/hist.before; t0=$(terms)
[ "$BACKEND" != etcd ] && { $D/watch_leader.sh $O/leaders.log & W=$!; }
DQ=$NAME RATE=1000 STALL=2 $BIN/dtool publish $O/pub $SECS confirm amqp://t:t@127.0.0.1 amqp://t:t@127.0.0.2 amqp://t:t@127.0.0.3 > $O/pub.out 2>&1 & P=$!
sleep 3
# optional fault loop alongside the load, e.g. FAULT="f1_loop_v2.sh fkill 8"
[ -n "$FAULT" ] && { $D/$FAULT $O > $O/fault.out 2>&1 & FP=$!; }
case $LOAD in
  dd) end=$((SECONDS + SECS - 8)); i=0
      # overwrite a kept file, so dirty pages are written back instead of dropped by rm
      while [ $SECONDS -lt $end ]; do dd if=/dev/zero of=/tmp/lmqf/big bs=1M count=${DD_MB:-4000} conv=notrunc status=none; i=$((i+1)); done
      rm -f /tmp/lmqf/big
      echo "dd rounds: $i x ${DD_MB:-4000} MB" > $O/load.out ;;
  pub1mb) L=$($C leader); [ -z "$L" ] && L=1
      $BIN/lavinmqperf throughput --uri=amqp://t:t@127.0.0.$L -x 4 -y 2 -s 1048576 -p -c 50 -u bigq -z $((SECS - 8)) -q > $O/load.out 2>&1 ;;
  idle) sleep $((SECS - 8)) ;;
esac
wait $P; [ -n "$FP" ] && { pkill -P $FP 2>/dev/null; kill $FP 2>/dev/null; }; [ -n "$W" ] && kill $W
hist > $O/hist.after; t1=$(terms)
{
  echo "== $NAME load=$LOAD ${SECS}s backend=${BACKEND:-raft}"
  cat $O/load.out 2>/dev/null | tail -3
  [ -n "$FAULT" ] && echo "fault: $FAULT; $(grep -c 'ISR not full' $O/loop.log 2>/dev/null) ISR-not-full; $(grep -c action= $O/loop.log 2>/dev/null) iterations"
  grep '^published' $O/pub.out
  echo "confirm gaps >0.5s: $($D/gaps.sh $O/pub.progress 0.5)"
  [ "$BACKEND" != etcd ] && echo "elections (max term delta): $((t1 - t0)); leader timeline: $(awk '{print $2"@"$3}' $O/leaders.log | tr '\n' ' ')"
  # per node: saves in this run by latency bucket (delta of cumulative buckets)
  paste <(sort $O/hist.before) <(sort $O/hist.after) | awk '{split($2,a,"\""); le=a[2]; d=$6-$3; print $1, le, d}' | awk '
    { n=$1; le=$2; c=$3; if (le=="+Inf") tot[n]=c; else cum[n,le]=c; keys[le]=1 }
    END { for (n in tot) { printf "%s saves=%d", n, tot[n];
      split("0.064 0.256 0.512 1.024 2.048", L, " ");
      for (i=1;i<=5;i++) printf " >%sms=%d", L[i]*1000, tot[n]-cum[n,L[i]]; printf "\n" } }' | sort
} | tee $O/summary
