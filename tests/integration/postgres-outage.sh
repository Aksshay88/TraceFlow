#!/bin/sh
set -eu
api=${TRACEFLOW_INTEGRATION_QUERY_API:-http://127.0.0.1:8080}

await_status() {
  expected=$1
  attempt=0
  while [ "$attempt" -lt 30 ]; do
    status=$(curl --silent --max-time 3 --output /dev/null --write-out '%{http_code}' "$api/readyz" || true)
    if [ "$status" = "$expected" ]; then return 0; fi
    attempt=$((attempt + 1))
    sleep 1
  done
  printf 'Readiness did not return HTTP %s. Last status: %s\n' "$expected" "$status" >&2
  return 1
}

await_status 200
trap 'docker compose "$@" up -d --wait postgres >/dev/null' EXIT
docker compose "$@" stop postgres
await_status 503
docker compose "$@" up -d --wait postgres
await_status 200
trap - EXIT
printf 'PostgreSQL outage: readiness returned 503, then recovered to 200.\n'
