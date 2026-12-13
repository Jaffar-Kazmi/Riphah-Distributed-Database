#!/usr/bin/env bash
# Pre-demo and pre-submission check. Runs inside the init container (see DEMO.md).
# Part 1 checks the live cluster, part 2 checks the files that must be in the repository.
set -uo pipefail

RESULTS_DIR="${RESULTS_DIR:-/results}"

mongosh --quiet --host mongos --port 27017 --file /scripts/preflight.js
cluster_status=$?

echo
echo "6. Result files (needed for the submission, in the results folder)"
missing=0
expected="baseline_results.csv cluster_results.csv results.csv baseline_per_op.csv cluster_per_op.csv benchmark_chart.png d2_evidence.txt"
for f in $expected; do
  if [ -s "$RESULTS_DIR/$f" ]; then
    printf '  PASS  %s\n' "$f"
  else
    printf '  FAIL  %s is missing\n' "$f"
    missing=$((missing + 1))
  fi
done
for f in "$RESULTS_DIR"/*; do
  [ -e "$f" ] || continue
  name=$(basename "$f")
  case " $expected .gitkeep " in
    *" $name "*) ;;
    *) printf '  NOTE  extra file %s (delete it or keep it on purpose)\n' "$name" ;;
  esac
done

echo
if [ "$cluster_status" -eq 0 ] && [ "$missing" -eq 0 ]; then
  echo "ALL CHECKS PASSED: ready for the demo and the submission"
  exit 0
fi
echo "NOT READY: fix the FAIL lines above"
exit 1
