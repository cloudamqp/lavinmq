#!/bin/bash
# diff.sh <prefix> <consumed-file> : lost confirmed ids, duplicates
P=$1; C=$2
sort -u $P.confirmed > $P.c.sorted
sort $C > $C.sorted
uniq -d $C.sorted > $C.dups
sort -u $C > $C.uniq
comm -23 $P.c.sorted $C.uniq > $P.lost
comm -13 $P.c.sorted $C.uniq > $P.unconfirmed_delivered
echo "confirmed=$(wc -l < $P.c.sorted) consumed=$(wc -l < $C) lost=$(wc -l < $P.lost) dup_ids=$(wc -l < $C.dups) dup_extra=$(( $(wc -l < $C) - $(wc -l < $C.uniq) )) unconfirmed_but_delivered=$(wc -l < $P.unconfirmed_delivered)"
