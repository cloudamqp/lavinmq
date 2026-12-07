#!/bin/bash
# verify.sh <dir>: pub.txt (id\tms), con.txt + drain.txt (id). Prints loss/dup/downtime.
d=$1
cut -f1 "$d/pub.txt" | sort -u >"$d/.confirmed"
cat "$d/con.txt" "$d/drain.txt" 2>/dev/null | sort >"$d/.all"
sort -u "$d/.all" >"$d/.recv"
lost=$(comm -23 "$d/.confirmed" "$d/.recv" | wc -l)
dups=$(uniq -d "$d/.all" | wc -l)
unconf=$(comm -13 "$d/.confirmed" "$d/.recv" | wc -l)
echo "confirmed=$(wc -l <"$d/.confirmed") received_unique=$(wc -l <"$d/.recv") LOST=$lost duplicated_ids=$dups received_unconfirmed=$unconf"
comm -23 "$d/.confirmed" "$d/.recv" | head -5 | sed 's/^/  lost id: /'
# publish gaps: time between consecutive confirm batches > 1s
cut -f2 "$d/pub.txt" | uniq | awk 'NR>1 && $1-p>300 {printf "  confirm gap %.1fs ending %s\n", ($1-p)/1000, strftime("%H:%M:%S", $1/1000, 1)} {p=$1}'
