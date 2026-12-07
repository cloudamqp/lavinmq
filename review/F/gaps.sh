#!/bin/bash
# gaps.sh <progress-file> [min_gap_s]: client-visible confirm gaps (no confirm progress) above min_gap
awk -v m=${2:-0.5} 'NR>1 { g=$1-p; if (g>m) printf "%.2f\n", g } { p=$1 }' $1 | sort -n | tr '\n' ' '; echo
