#!/bin/bash
# Runs a compiled spec binary as several processes in parallel, each with its
# share of the examples (Crystal's SPEC_SPLIT).
#
# Examples are shuffled before they are split, so all processes must get the
# same seed, or their shares overlap and leave examples out. SPEC_SEED sets it.
#
# Usage: spec/run_parallel.sh PROCESSES BINARY [spec runner options]
set -u

processes=$1
bin=$2
shift 2
args=("$@" --order "${SPEC_SEED:-$RANDOM}")

((processes > 1)) || exec "$bin" "${args[@]}"

logdir=$(mktemp -d "${TMPDIR:-/tmp}/lavinmq-spec-logs.XXXXXX")
trap 'kill $(jobs -p) 2>/dev/null; exit 130' INT TERM

pids=()
for ((i = 0; i < processes; i++)); do
  SPEC_SPLIT="$i%$processes" "$bin" "${args[@]}" > "$logdir/$i.log" 2>&1 &
  pids+=($!)
done
echo "Running specs in $processes processes: ${args[*]}"

failed=()
for i in "${!pids[@]}"; do
  log="$logdir/$i.log"
  if wait "${pids[i]}"; then
    echo "[$i] $(grep -E '^[0-9]+ examples, ' "$log" | tail -n 1)"
  else
    failed+=("$i")
    echo "[$i] FAILED"
    # Only the report, unless the process died before it got to write one
    if grep -q '^Failures:$' "$log"; then
      sed -n '/^Failures:$/,$p' "$log"
    else
      cat "$log"
    fi
  fi
done

echo
cat "$logdir"/*.log | awk -v elapsed="$SECONDS" '
  /^[0-9]+ examples, / { examples += $1; failures += $3; errors += $5; pending += $7 }
  END {
    printf "Finished in %d:%02d minutes\n", elapsed / 60, elapsed % 60
    printf "%d examples, %d failures, %d errors, %d pending\n", examples, failures, errors, pending
  }'

if ((${#failed[@]} == 0)); then
  rm -rf "$logdir"
  exit 0
fi

echo
echo "Full output in $logdir. Run a failed process again with:"
for i in "${failed[@]}"; do
  echo "  SPEC_SPLIT='$i%$processes' $bin ${args[*]}"
done
exit 1
