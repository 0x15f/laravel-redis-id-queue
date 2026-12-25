#!/bin/sh
# Isolated Redis. Never apply CONFIG SET to a caller-supplied instance.
set -eu
cd "$(dirname "$0")/.."
horizon=${1:?Pass a Horizon checkout with Testbench dependencies}
test -f "$horizon/vendor/autoload.php"
unset REDIS_URL REDIS_USERNAME REDIS_PASSWORD REDISCLI_AUTH
image=redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2
id=$(docker run --rm -d -p 127.0.0.1:16845:16845 "$image" \
    redis-server --port 16845 --maxmemory 64mb --maxmemory-policy noeviction \
    --save '' --appendonly no)
trap 'docker rm -f "$id" >/dev/null 2>&1 || true' EXIT
trap 'exit 1' HUP INT TERM
i=0
until run=$(docker exec "$id" redis-cli -p 16845 INFO server | tr -d '\r' | sed -n 's/^run_id://p') && [ -n "$run" ]; do
    i=$((i+1))
    if [ "$i" -gt 40 ]; then
        docker logs "$id" >&2 || true
        exit 1
    fi
    sleep 0.25
done
for client in phpredis predis; do
    IDQ_TEST_NODE="$run" REDIS_CLIENT="$client" REDIS_PORT=16845 php tests/tag-permissions.php "$horizon"
    IDQ_TEST_NODE="$run" REDIS_CLIENT="$client" REDIS_PORT=16845 php tests/pressure.php "$horizon"
done
