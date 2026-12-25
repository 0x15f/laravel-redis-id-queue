# Redis queue polling cost

An idle worker used to run one script to check migration and a second to reserve. When neither a delay nor a lease has expired, a single script now checks for migrations and attempts a reservation. If jobs are due, the same script moves them and returns the migration result. The worker publishes the Horizon event before requesting a reservation. **A poll that migrates due jobs still needs two round trips**, as in v0.3.0. That first request now includes the reservation arguments and one extra key.

Both clients now send the script digest with `EVALSHA`. Redis can evict scripts, or a promoted replica may have a cold cache. Only an explicit `NOSCRIPT` response triggers the full `EVAL`. Check the worker's Redis ACL for `EVALSHA` and `EVAL`. A disconnect after a write still has an uncertain outcome.

## Measurements

Each cell compares **v0.3.0 → new polling**. Idle measures one empty poll. Ready measures enqueue, poll and acknowledgement. Due measures one delayed enqueue already due, migration with the body, reservation and acknowledgement. All three use the same queue name, prefix and 32-character tokens in both versions. This isolates the store from shorter IDs, command serialization, worker execution and Horizon events. Job bodies are 256 bytes. The CPU and operations columns are sensitive to other activity on the shared host.

| Client | Case | Bytes/op | PHP CPU µs/op | Redis CPU µs/op | Ops/s | Traffic change |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | idle | 821.3 → 496.3 | 20.5 → 8.9 | 29.6 → 17.5 | 19,909.6 → 37,754.4 | -39.6% |
| PhpRedis | ready | 2,039.3 → 1,714.3 | 42.1 → 26.4 | 87.7 → 73.3 | 7,703.9 → 10,112.8 | -15.9% |
| PhpRedis | due | 2,321.3 → 2,424.3 | 42.8 → 37.6 | 95.9 → 101.1 | 7,209.2 → 7,222.6 | +4.4% |
| Predis | idle | 3,329.3 → 496.3 | 26.3 → 13.2 | 36.1 → 17.6 | 15,330.5 → 32,523.8 | -85.1% |
| Predis | ready | 5,873.3 → 1,714.3 | 58.8 → 43.4 | 100.8 → 79.2 | 6,269.0 → 8,134.6 | -70.8% |
| Predis | due | 6,155.3 → 2,424.3 | 61.5 → 67.8 | 109.7 → 107.0 | 5,878.8 → 5,739.4 | -60.6% |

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
