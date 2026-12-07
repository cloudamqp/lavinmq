#!/bin/bash
# verify.sh OUTDIR : diff confirmed ids vs drained ids
d=$1
sort -u $d/confirmed.txt > $d/c.sorted
sort $d/drained.txt > $d/d.all
uniq $d/d.all > $d/d.sorted
missing=$(comm -23 $d/c.sorted $d/d.sorted | wc -l)
dups=$(( $(wc -l < $d/d.all) - $(wc -l < $d/d.sorted) ))
extra=$(comm -13 $d/c.sorted $d/d.sorted | wc -l)
echo "confirmed=$(wc -l < $d/c.sorted) drained=$(wc -l < $d/d.all) missing=$missing duplicates=$dups unconfirmed_present=$extra"
