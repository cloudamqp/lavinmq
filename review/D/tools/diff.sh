#!/bin/bash
# diff.sh confirmed.txt consumed.txt -> missing / duplicates
c=$1; g=$2
sort -n -u "$c" > "$c.s"; sort -n "$g" > "$g.all"; sort -n -u "$g" > "$g.s"
echo "confirmed=$(wc -l < "$c.s") consumed_total=$(wc -l < "$g.all") consumed_unique=$(wc -l < "$g.s")"
echo "missing=$(comm -23 "$c.s" "$g.s" | wc -l) duplicates=$(( $(wc -l < "$g.all") - $(wc -l < "$g.s") )) unconfirmed_extra=$(comm -13 "$c.s" "$g.s" | wc -l)"
comm -23 "$c.s" "$g.s" | head -5
