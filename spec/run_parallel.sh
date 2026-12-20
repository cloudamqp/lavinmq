#!/bin/sh
# Runs a compiled spec binary as several processes in parallel, each with its
# share of the examples (Crystal's SPEC_SPLIT).
#
# Examples are shuffled before they are split, so all processes must get the
# same seed, or their shares overlap and leave examples out. SPEC_SEED sets it.
#
# Usage: spec/run_parallel.sh JOBS BINARY [spec runner options]
set -u

jobs=$1
bin=$2
shift 2

seed=${SPEC_SEED:-$(awk 'BEGIN { srand(); print int(rand() * 100000) }')}
set -- "$@" --order "$seed"

[ "$jobs" -gt 1 ] || exec "$bin" "$@"

logdir=$(mktemp -d "${TMPDIR:-/tmp}/lavinmq-spec-logs.XXXXXX")
started=$(date +%s)
pids=""
trap 'kill $pids 2>/dev/null; exit 130' INT TERM

i=0
while [ "$i" -lt "$jobs" ]; do
  SPEC_SPLIT="$i%$jobs" "$bin" "$@" > "$logdir/$i.log" 2>&1 &
  pids="$pids $!"
  i=$((i + 1))
done
echo "Running specs in $jobs processes, with seed $seed"

failed=""
i=0
for pid in $pids; do
  log="$logdir/$i.log"
  if wait "$pid"; then
    echo "[$i] $(grep -E '^[0-9]+ examples, ' "$log" | tail -n 1)"
  else
    failed="$failed $i"
    echo "[$i] FAILED"
    # Only the report, unless the process died before it got to write one
    if grep -q '^Failures:$' "$log"; then
      sed -n '/^Failures:$/,$p' "$log"
    else
      cat "$log"
    fi
  fi
  i=$((i + 1))
done

echo
cat "$logdir"/*.log | awk -v elapsed=$(($(date +%s) - started)) '
  /^[0-9]+ examples, / { examples += $1; failures += $3; errors += $5; pending += $7 }
  END {
    printf "Finished in %d:%02d minutes\n", elapsed / 60, elapsed % 60
    printf "%d examples, %d failures, %d errors, %d pending\n", examples, failures, errors, pending
  }'

if [ -z "$failed" ]; then
  rm -rf "$logdir"
  exit 0
fi

echo
echo "Full output in $logdir. Run a failed process again with:"
for i in $failed; do
  echo "  SPEC_SPLIT='$i%$jobs' $bin $*"
done
exit 1
