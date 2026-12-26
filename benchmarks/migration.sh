set -euo pipefail
horizon=$(realpath "${1:?Horizon}")
baseline=$(realpath "${2:?v0.3.0}")
previous=$(realpath "${3:?7f55613}")
candidate=$(realpath "${4:-.}")
out=${5:?new output file}
cpu=${6:-2}
here=$(cd "$(dirname "$0")" && pwd)
test ! -e "$out"
image=redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2
args=(--rm -d --network host --cpuset-cpus "$cpu" "$image" redis-server --bind 127.0.0.1 --save '' --appendonly no --unixsocket /tmp/redis.sock)
m=$(docker run "${args[@]}" --port 16436 --repl-diskless-sync-delay 0 --repl-ping-replica-period 300)
trap 'docker rm -f "$m" ${s:-} >/dev/null 2>&1 || true' EXIT
sleep 1
run_id() {
    docker exec "$1" redis-cli -s /tmp/redis.sock info server | tr -d '\r' | sed -n 's/^run_id://p'
}
master=$(run_id "$m")
test -n "$master"
s=$(docker run "${args[@]}" --port 16437 --replicaof 127.0.0.1 16436)
sleep 1
slave=$(run_id "$s")
test -n "$slave"
declare -A roots=([a]="$baseline" [b]="$previous" [c]="$candidate")
declare -A labels=([a]=v0.3.0 [b]=7f55613 [c]=candidate)
declare -A digest
for id in a b c; do
    digest[$id]=$(python3 "$candidate/benchmarks/performance.py" fingerprint "${roots[$id]}")
done
test "${digest[a]}" = 97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989
test "${digest[b]}" = 565279d09457649024e385e6c466db27f8c90702328ed98816f429c6c5657d36
for order in abc acb bac bca cab cba; do
    for i in 0 1 2; do
        id=${order:i:1}
        taskset -c "$cpu" php "$here/migration.php" "${roots[$id]}" "$horizon" "$master" "$slave" "${labels[$id]}" "$order" "${digest[$id]}" >>"$out"
    done
done
