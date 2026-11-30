#!/bin/sh
# Two isolated gateway instances share the local demo order service.
set -eu
container=
cleanup() {
    if [ -n "$container" ]; then docker stop -t 8 "$container" >/dev/null; fi
}
trap cleanup EXIT
trap 'exit 1' INT TERM

for version in demo-v1 demo-v2; do
    container=$(docker compose run -d --rm --no-deps -p 127.0.0.1::8080 -e "DEMO_SERVICE_VERSION=$version" demo-gateway)
    address=$(docker port "$container" 8080/tcp)
    DEMO_URL="http://$address"
    export DEMO_URL
    curl -fsS --retry 10 --retry-delay 1 --retry-connrefused --max-time 2 "$DEMO_URL/healthz"
    sh demo/load-generator/run.sh success 2
    if [ "$version" = demo-v1 ]; then
        sh demo/load-generator/run.sh success 1
    else
        sh demo/load-generator/run.sh payment-timeout 1
    fi
    cleanup
    container=
done
