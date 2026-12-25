#!/bin/sh
# Three disposable, loopback-only primaries for the integration suite.
set -eu
unset REDISCLI_AUTH
dir=$(mktemp -d "${TMPDIR:-/tmp}/id-queue-cluster.XXXXXXXX")
ports="17400 17401 17402"
nodes=""
# Redis 8.12+ requires an explicit opt-in for a plaintext bus. Both bus
# and client sockets in this disposable cluster bind to loopback only.
set --
case "$(redis-server --version)" in
    *"v=8.1"[2-9].*|*"v=8."[2-9][0-9].*|*"v=9."*) set -- --cluster-bus-port-protected-mode no ;;
esac
for port in $ports; do
    node="$dir/$port"
    mkdir "$node"
    redis-server "$@" --bind 127.0.0.1 --port "$port" --dir "$node" \
        --cluster-enabled yes --cluster-config-file nodes.conf \
        --cluster-announce-ip 127.0.0.1 --cluster-require-full-coverage yes \
        --save '' --appendonly no --daemonize yes --pidfile "$node/server.pid" \
        --logfile "$node/server.log"
    nodes="$nodes 127.0.0.1:$port"
done

# Never send CLUSTER commands to unrelated processes on these ports.
for port in $ports; do
    attempts=0
    until [ -s "$dir/$port/server.pid" ] && \
        redis-cli -h 127.0.0.1 -p "$port" INFO server 2>/dev/null | tr -d '\r' | \
            grep -qx "process_id:$(cat "$dir/$port/server.pid")"; do
        attempts=$((attempts + 1))
        if [ "$attempts" -ge 50 ]; then
            cat "$dir/$port/server.log" >&2
            exit 1
        fi
        sleep 0.1
    done
done

# All node addresses above are fixed loopback literals.
# shellcheck disable=SC2086
redis-cli --cluster create $nodes --cluster-replicas 0 --cluster-yes
for port in $ports; do
    attempts=0
    until redis-cli -h 127.0.0.1 -p "$port" CLUSTER INFO | grep -q '^cluster_state:ok'; do
        attempts=$((attempts + 1))
        if [ "$attempts" -ge 100 ]; then
            cat "$dir/$port/server.log" >&2
            exit 1
        fi
        sleep 0.1
    done
done
echo "Cluster ready on 127.0.0.1 ports $ports ($dir)"
