#!/bin/sh
# Disposable Redis Cluster for planned promotion tests. Linux Docker host only.
set -eu
cd "$(dirname "$0")/.."
horizon=${1:?Pass a Horizon checkout with Testbench dependencies}
test -f "$horizon/vendor/autoload.php"
# A crash leaves one shard without a replica. Start fresh for each client.
if [ "${IDQ_CRASH_TEST:-0}" = 1 ] && [ "$#" = 1 ]; then
    sh scripts/failover.sh "$horizon" phpredis
    sh scripts/failover.sh "$horizon" predis
    exit
fi
unset REDIS_URL REDIS_USERNAME REDIS_PASSWORD REDISCLI_AUTH
# The cluster only listens on loopback. Keep all files in the disposable container.
image=${IDQ_FAILOVER_IMAGE:-redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2}
cluster=$(docker run --rm -d --network host --entrypoint sh "$image" -ec '
    nodes=""
    dir=$(mktemp -d)
    for port in 17500 17501 17502 17503 17504 17505; do
        mkdir "$dir/$port"
        redis-server --port "$port" --bind 127.0.0.1 --dir "$dir/$port" \
            --cluster-enabled yes --cluster-announce-ip 127.0.0.1 \
            --cluster-bus-port-protected-mode no --cluster-config-file nodes.conf \
            --cluster-node-timeout 3000 --repl-diskless-sync-delay 0 \
            --save "" --appendonly no --daemonize no > "$dir/$port/server.log" 2>&1 &
        echo $! > "$dir/$port/pid"
        nodes="$nodes 127.0.0.1:$port"
    done
    # Verify the process listening on every port is ours before creating the cluster.
    for port in 17500 17501 17502 17503 17504 17505; do
        pid=$(cat "$dir/$port/pid")
        count=0
        while :; do
            if ! kill -0 "$pid" 2>/dev/null || [ "$count" -gt 50 ]; then
                cat "$dir/$port/server.log" >&2
                exit 1
            fi
            info=$(redis-cli -p "$port" info server 2>/dev/null | tr -d "\r")
            if echo "$info" | grep -qx "process_id:$pid"; then
                echo "$info" | sed -n "s/^run_id://p" >> "$dir/ids"
                break
            fi
            count=$((count + 1))
            sleep 0.1
        done
    done
    redis-cli --cluster create $nodes --cluster-replicas 1 --cluster-yes
    for port in 17500 17501 17502 17503 17504 17505; do
        cp "$dir/$port/pid" "/tmp/owned-pid-$port"
    done
    cp "$dir/ids" /tmp/owned-nodes
    wait
')
trap 'docker rm -f "$cluster" >/dev/null 2>&1 || true' EXIT
trap 'exit 1' HUP INT TERM
count=0
until ids=$(docker exec "$cluster" cat /tmp/owned-nodes 2>/dev/null); do
    count=$((count+1))
    if [ "$count" -gt 60 ] || ! docker inspect "$cluster" >/dev/null 2>&1; then
        docker logs "$cluster" >&2 || true
        exit 1
    fi
    sleep 0.5
done
if [ "$#" = 1 ]; then set -- "$horizon" phpredis predis; fi
shift
for client in "$@"; do
    IDQ_TEST_NODE_IDS="$ids" IDQ_TEST_DOCKER="$cluster" REDIS_CLIENT="$client" php tests/failover.php "$horizon"
done
