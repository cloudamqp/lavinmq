#!/bin/bash
# E1/E2: rsync-style replacement at the same address. ROLE=follower|leader
source $(dirname $0)/lib.sh; source $(dirname $0)/common_setup.sh
ROLE=${ROLE:-follower}; OUT=${OUT:-$S/out_e1}
rm -rf $OUT; mkdir -p $OUT
fresh3 || exit 1
prefill ${PREFILL_MB:-300}
if [ $ROLE = leader ]; then T=$LEADER; else T=$(( LEADER % 3 + 1 )); fi
echo "$(ts) target node $T ($ROLE), leader $LEADER" | tee -a $S/events.log
poller_start $OUT
lg_start $OUT amqp://test:test@127.0.0.$LEADER,amqp://test:test@127.0.0.$(( LEADER % 3 + 1 )),amqp://test:test@127.0.0.$(( (LEADER+1) % 3 + 1 ))
sleep 5
t0=$(date +%s.%N)
echo "$(ts) rsync 1 (live)" | tee -a $S/events.log
rsync -a --delete $S/d$T/ $S/d$T.new/
t1=$(date +%s.%N)
stopn $T
t2=$(date +%s.%N)
echo "$(ts) rsync 2 (final)" | tee -a $S/events.log
rsync -a --delete $S/d$T/ $S/d$T.new/
t3=$(date +%s.%N)
start $T $S/d$T.new
wait_isr $(( T % 3 + 1 )) 127.0.0.$T && echo "$(ts) node $T back in ISR" | tee -a $S/events.log
t4=$(date +%s.%N)
sleep 10
lg_stop $OUT
poller_stop $OUT
L=$(wait_leader 1); L=${L%%:*}; L=${L##*.}
python3 -c "print('rsync1=%.2fs stop=%.2fs rsync2=%.2fs node_down=%.2fs (stop->back in isr %.2fs)'%($t1-$t0,$t2-$t1,$t3-$t2,$t4-$t1,$t4-$t2))" | tee $OUT/timing.txt
grep -E "gap|error|connected" $OUT/loadgen.log | tee $OUT/gaps.txt
drain $OUT $L | tee $OUT/verify.txt
for n in 1 2 3; do grep -iE "conflict|same clustering id|refus|not a member|warn|error" $S/log$n.log | grep -v "^$" | tail -20 > $OUT/log$n.grep; done
cp $S/events.log $S/log*.log $OUT/
