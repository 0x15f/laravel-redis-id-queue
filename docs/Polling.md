# Redis queue polling cost at 5587050

See the [updated delayed-job benchmark](Due.md) for single-call plain migration and reuse of a migrated Horizon body.

An idle worker used to run one script to check migration and a second to reserve. When neither a delay nor a lease has expired, a single script now checks for migrations and attempts a reservation. If jobs are due, the same script moves them and returns the migration result. The worker publishes the Horizon event before requesting a reservation. **A poll that migrates due jobs still needs two round trips**, as in v0.3.0. That first request now includes the reservation arguments and one extra key.

Both clients now send the script digest with `EVALSHA`. Redis can evict scripts, or a promoted replica may have a cold cache. Only an explicit `NOSCRIPT` response triggers the full `EVAL`. Check the worker's Redis ACL for `EVALSHA` and `EVAL`. A disconnect after a write still has an uncertain outcome.

## Measurements

Each cell compares **v0.3.0 → new polling**. Idle measures one empty poll. Ready measures enqueue, poll and acknowledgement. Due measures one delayed enqueue already due, migration with the body, reservation and acknowledgement. All three use the same queue name, prefix and 32-character tokens in both versions. This isolates the store from shorter IDs, command serialization, worker execution and Horizon events. Job bodies are 256 bytes. The CPU and operations columns are sensitive to other activity on the shared host.

| Client | Case | Bytes/op | PHP CPU µs/op | Redis CPU µs/op | Ops/s | Traffic change |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | idle | 821.3 → 496.3 | 18.3 → 7.9 | 25.5 → 15.9 | 22,849.7 → 42,018.5 | -39.6% |
| PhpRedis | ready | 2,039.3 → 1,714.3 | 35.3 → 24.7 | 70.4 → 66.3 | 9,558.4 → 10,995.3 | -15.9% |
| PhpRedis | due | 2,321.3 → 2,424.3 | 41.7 → 30.9 | 90.7 → 83.4 | 7,553.8 → 8,805.4 | +4.4% |
| Predis | idle | 3,329.3 → 496.3 | 23.9 → 11.2 | 32.7 → 14.3 | 17,662.4 → 39,516.9 | -85.1% |
| Predis | ready | 5,873.3 → 1,714.3 | 49.0 → 33.9 | 80.1 → 55.7 | 7,771.6 → 11,232.7 | -70.8% |
| Predis | due | 6,155.3 → 2,424.3 | 54.6 → 55.9 | 92.7 → 86.7 | 6,790.0 → 7,101.1 | -60.6% |

Values are medians across four batches, each with 50 warmups and 500 measured operations. Versions alternate in ABBA order. PHP and Redis shared logical CPU 2 to reduce scheduling variance. Production network latency and parallelism can change timing substantially. Runtime was PHP 8.4.29 with Redis 8.12.2 on loopback. Traffic uses the change in Redis `INFO` input and output counters including the monitoring sample, excluding replication, TCP and TLS. CPU uses `getrusage()` in PHP and user plus system CPU counters from Redis. Each batch checks delivered IDs, bodies, attempts, successful acknowledgements and final queue depth. See the [raw results](../results/poll.jsonl).

## Reproduce

Prepare the [Horizon fixture](../TESTING.md) and run these commands from the repository root with Docker on Linux and port 16387 available. Keep Redis isolated and avoid running other benchmarks simultaneously.

```bash
set -euo pipefail
work=$(mktemp -d)
horizon=/path/to/horizon
git archive v0.3.0 | tar -x -C "$work"
container=$(docker run -d --rm --network host --cpuset-cpus 2 redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2 \
    redis-server --bind 127.0.0.1 --port 16387 --unixsocket /tmp/meter.sock --save '' --appendonly no)
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT
sleep 1
run=$(docker exec "$container" redis-cli -s /tmp/meter.sock INFO server | tr -d '\r' | sed -n 's/^run_id://p')
test -n "$run"
for source in "$work" . . "$work" "$work" . . "$work"; do
    for client in phpredis predis; do
        taskset -c 2 php benchmarks/poll.php "$source" "$horizon" "$client" "$run"
    done
done > "$work/poll.jsonl"
echo "$work/poll.jsonl"
```
