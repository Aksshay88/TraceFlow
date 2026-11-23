#!/bin/sh
set -eu

scenario=${1:-success}
count=${2:-1}
case "$scenario" in
  success|duplicate-event|worker-crash|delayed-processing) expected=202 ;;
  payment-timeout) expected=504 ;;
  payment-unavailable) expected=502 ;;
  database-failure) expected=503 ;;
  *) printf 'Unknown scenario: %s\n' "$scenario" >&2; exit 2 ;;
esac
case "$count" in
  ''|*[!0-9]*) printf 'Count must be an integer from 1 to 1000.\n' >&2; exit 2 ;;
esac
if [ "${#count}" -gt 4 ] || [ "$count" -lt 1 ] || [ "$count" -gt 1000 ]; then
  printf 'Count must be an integer from 1 to 1000.\n' >&2
  exit 2
fi

body=$(mktemp)
trap 'rm -f "$body"' EXIT
i=0
while [ "$i" -lt "$count" ]; do
  status=$(curl --silent --show-error --max-time 10 --output "$body" --write-out '%{http_code}' \
    -H 'Content-Type: application/json' \
    --data "{\"scenario\":\"$scenario\",\"quantity\":1}" \
    "${DEMO_URL:-http://127.0.0.1:8090}/orders")
  cat "$body"
  if [ "$status" != "$expected" ]; then
    printf 'Scenario %s returned HTTP %s, expected %s.\n' "$scenario" "$status" "$expected" >&2
    exit 1
  fi
  i=$((i + 1))
done
