#!/bin/bash
# verify.sh CONFIRMED_FILE: drains the queue and diffs against confirmed ids
D=$(dirname $0)
conf=$1
$D/drain > $conf.drained 2>$conf.drain.err || { echo "DRAIN FAILED: $(cat $conf.drain.err)"; exit 2; }
sort $conf | uniq > $conf.c
sort $conf.drained > $conf.d.all
uniq $conf.d.all > $conf.d
lost=$(comm -23 $conf.c $conf.d | wc -l)
dups=$(( $(wc -l < $conf.d.all) - $(wc -l < $conf.d) ))
echo "confirmed=$(wc -l < $conf.c) drained=$(wc -l < $conf.d.all) lost_confirmed=$lost duplicates=$dups unconfirmed_present=$(comm -13 $conf.c $conf.d | wc -l)"
[ $lost -gt 0 ] && comm -23 $conf.c $conf.d | head -5
exit 0
