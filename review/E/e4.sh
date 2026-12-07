#!/bin/bash
# E4: raft-native replacement keeping the SAME address with a new id.
# VARIANT=remove_first: stop old, remove old id, wipe, start new at same address, add, promote.
# VARIANT=add_while_member: stop old, wipe, start new (new id) at same address while old id is still a member.
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
VARIANT=${VARIANT:-remove_first}; OUT=${OUT:-$S/out_e4_$VARIANT}
rm -rf $OUT; mkdir -p $OUT
fresh3 || exit 1
prefill ${PREFILL_MB:-300}
F=$(( LEADER % 3 + 1 )); OTHER=$(( F % 3 + 1 ))
echo "$(ts) E4 $VARIANT: replace follower $F at same address, leader $LEADER" | tee -a $S/events.log
OLDID=$(api $LEADER /api/cluster | python3 -c "import json,sys;print([m['node_id'] for m in json.load(sys.stdin)['members'] if m['address'].startswith('127.0.0.$F:')][0])")
echo "old id $OLDID" | tee -a $OUT/ctl.log
poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.$LEADER,amqp://test:test@127.0.0.$OTHER
sleep 5
t0=$(date +%s.%N)
stopn $F
if [ $VARIANT = remove_first ]; then
  ctl $LEADER remove_cluster_member $OLDID 2>&1 | tee -a $OUT/ctl.log; echo
  echo "$(ts) removed old id" | tee -a $S/events.log
fi
rm -rf $S/d$F
start $F
sleep 3
echo "$(ts) add_cluster_member 127.0.0.$F:5680" | tee -a $S/events.log
ctl $LEADER add_cluster_member 127.0.0.$F:5680 2>&1 | tee -a $OUT/ctl.log; echo
if [ $VARIANT = add_while_member ]; then
  sleep 5
  echo "$(ts) status while new node at old address (old id still member):" | tee -a $OUT/ctl.log
  ctl $LEADER cluster_status 2>&1 | tee -a $OUT/ctl.log
  echo "$(ts) remove old id, then add" | tee -a $S/events.log
  ctl $LEADER remove_cluster_member $OLDID 2>&1 | tee -a $OUT/ctl.log; echo
  sleep 1
  for i in $(seq 1 50); do ctl $LEADER add_cluster_member 127.0.0.$F:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "pending|error|in use|couldn" || break; sleep 0.5; done
fi
wait_isr $LEADER 127.0.0.$F && echo "$(ts) new node in ISR" | tee -a $S/events.log
for i in $(seq 1 100); do ctl $LEADER promote_cluster_member 127.0.0.$F:5680 2>&1 | tee -a $OUT/ctl.log | grep -qiE "caught|pending|error|not " || break; sleep 0.2; done
echo "$(ts) promoted" | tee -a $S/events.log
t1=$(date +%s.%N)
sleep 5
lg_stop $OUT; poller_stop $OUT
ctl $LEADER cluster_status > $OUT/final_status.txt 2>&1; cat $OUT/final_status.txt
python3 -c "print('reduced-redundancy window (old stopped -> new voter) %.2fs'%($t1-$t0))" | tee $OUT/timing.txt
grep -E "gap|error|connected|STALL" $OUT/loadgen.log | tee $OUT/gaps.txt
drain $OUT $LEADER | tee $OUT/verify.txt
for n in 1 2 3; do grep -iE "conflict|clustering id|refus|not a member|isn't a member|unknown|WARN|ERROR" $S/log$n.log | grep -v "mmap\|max_map\|limits should" > $OUT/log$n.grep; done
cp $S/events.log $S/log*.log $OUT/
