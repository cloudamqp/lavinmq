#!/bin/sh
# Runs a compiled spec binary as several processes in parallel, each with its
# share of the examples (Crystal's SPEC_SPLIT), plus one process for the
# examples that use fixed ports (see SPEC_FIXED_PORTS in spec_helper.cr).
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
names="fixed_ports"
pids=""
trap 'kill $pids 2>/dev/null; exit 130' INT TERM

SPEC_FIXED_PORTS=only "$bin" "$@" > "$logdir/fixed_ports.log" 2>&1 &
pids="$!"
i=0
while [ "$i" -lt "$jobs" ]; do
  SPEC_FIXED_PORTS=skip SPEC_SPLIT="$i%$jobs" "$bin" "$@" > "$logdir/$i.log" 2>&1 &
  pids="$pids $!"
  names="$names $i"
  i=$((i + 1))
done
echo "Running specs in $jobs processes, and those using fixed ports in one more, with seed $seed"

failed=""
waiting=$pids
for name in $names; do
  pid=${waiting%% *}
  waiting=${waiting#* }
  log="$logdir/$name.log"
  if wait "$pid"; then
    echo "[$name] $(grep -E '^[0-9]+ examples, ' "$log" | tail -n 1)"
  else
    failed="$failed $name"
    echo "[$name] FAILED"
    # Only the report, unless the process died before it got to write one
    if grep -q '^Failures:$' "$log"; then
      sed -n '/^Failures:$/,$p' "$log"
    else
      cat "$log"
    fi
  fi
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
for name in $failed; do
  if [ "$name" = fixed_ports ]; then
    env="SPEC_FIXED_PORTS=only"
  else
    env="SPEC_FIXED_PORTS=skip SPEC_SPLIT='$name%$jobs'"
  fi
  echo "  $env $bin $*"
done
exit 1
