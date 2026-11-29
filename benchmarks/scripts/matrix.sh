#!/bin/sh
# Each cell generates demo orders and investigations in the selected local stack.
set -eu
out=${1:?usage: matrix.sh OUTPUT_DIRECTORY}
duration=${BENCH_SECONDS:-60}
mkdir -p "$out"
for scenario in success payment-timeout; do
  for workers in 1 4; do
    file="$out/$scenario-$workers.json"
    python3 "$(dirname "$0")/demo.py" --seconds "$duration" --workers "$workers" --scenario "$scenario" \
      --gateway "${DEMO_URL:-http://127.0.0.1:8090}" --api "${QUERY_URL:-http://127.0.0.1:8080}" > "$file.tmp"
    mv "$file.tmp" "$file"
  done
done
