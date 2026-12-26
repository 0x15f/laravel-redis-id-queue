# Allocate Redis attempt counters on first reservation

For a backlog of 650 jobs, the default driver stored 55,112 bytes of zero counters. With sparse attempts enabled, that hash occupied zero bytes before reservation. The saving was **84.8 bytes per waiting job** on this Redis build. The setting matters most when many small jobs wait for workers. It does little for a queue that normally drains immediately.

## Rollout

1. Upgrade workers, producers and any processes that inspect queues. Leave `ID_QUEUE_SPARSE_ATTEMPTS` off. Update custom queue monitors to use [list and sorted set counts](../OPERATIONS.md#what-to-monitor). Older readers can miss a queue containing only fresh jobs when scanning for `:attempts` or misread a missing field during inspection.
2. In application-wide ID mode, set `ID_QUEUE_SPARSE_ATTEMPTS=true`. For a manual `redis-id` or `horizon-id` connection, add `'sparse_attempts' => true` to that connection. A connection override takes priority. Refresh cached configuration and restart long-lived processes.
3. Check normal job counts, retry attempts, memory headroom and queue wait time. No change to the job class, encoded body, JSON migration mode or Horizon record is required.

**Rollback** by disabling the setting and restarting producers. New jobs will again have explicit counters. Keep the updated readers until previously dispatched sparse jobs have drained, including delayed jobs. Do not delete the attempts hash to convert a backlog.

Redis still checks for an existing attempt field before it inserts a job. Only new zero counts can be omitted. The first reservation uses the existing atomic `HINCRBY` to create the field with value one. Deferrals can restore an explicit zero. Imported attempts, retries and expired leases keep their values. A reader now scans the ready, delayed, reserved and attempts keys for queue names. On installations with many queues this can add work to aggregate inspection. Leave spare capacity to allocate counters at reservation time.

## Results

The [immediate comparison](../results/counters.csv) processed 64,640 synthetic jobs on PhpRedis and Predis. Every case used Horizon without monitored tags. Four balanced orders compared v0.3.0, `c5ff423`, this build with the setting off (`dense`) and this build with it on (`sparse`). Each build occupied every position once. The table shows the median across 16 cases of the change in the per-case median.

| Sparse compared with | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Client bytes | Queued Redis keys | Retained Redis keys |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| v0.3.0 | +16.64% | −16.31% | −12.75% | −5.65% | −5.85% | −1.35% | +0.02% |
| `c5ff423` | +0.22% | −0.59% | −0.38% | unchanged | −0.01% | −0.62% | <0.01% |
| Same build with explicit zeros | +1.21% | −1.22% | −1.13% | unchanged | −0.01% | −0.64% | <0.01% |

All 16 cases beat v0.3.0 on throughput. The eight encrypted cases gained 15.74% at the median. Against `c5ff423`, ten cases were faster and the largest slowdown was 5.68% for PhpRedis with 150 plain 256 B jobs. With the option off the new build measured 1.74% slower at the median than `c5ff423`. Small timing changes on this shared machine may reflect noise. The measurements do not support a claim of 99.99% improvement.

**Queued Redis keys** includes pending Horizon history. For the 650-job batches the setting alone saved 2.16% with Horizon included, or 6.01% counting just queue keys. The initial counter hash cost 27.7 bytes/job at 150 jobs and 84.8 at 650. Redis uses different internal representations depending on hash size and configuration. These figures come from `MEMORY USAGE ... SAMPLES 0` summed across keys in an isolated database. They exclude client buffers, script caches and process RSS. Retained keys are measured after processing, when the attempts hash has been removed in every build.

Jobs/s and CPU include dispatch and processing. Peak PHP heap is the larger incremental peak across those phases. Application traffic includes one read of each completed dashboard record. Redis command counts include commands inside Lua. Each successful immediate job took 66 Redis operations on v0.3.0, 55 on `c5ff423` and the new default, and 54 with sparse attempts.

The [replica test](../results/counter-replica.csv) processed 7,500 delayed jobs through a real local primary and replica. Compared with `c5ff423`, sparse attempts saved 90–93 bytes/job on the replication stream and less than three bytes/job on the application link. For encrypted 64 KiB inputs, enabling [IQ3 packing](Encryption.md#pack-encrypted-commands) on top of sparse attempts saved another 39.7–42.7% of client traffic and 37.6–42.0% of replication traffic. IQ3 requires its own reader upgrade. None of these tests include TLS, cross-zone latency or production handlers.

## Validation

Native macOS, PHP 8.5.13, Laravel 13.48, Horizon 5.52, Redis 8.2.3 with libc, PhpRedis 6.3.0, Predis 3.8.2 and Zstd level 3. Compression was enabled for encrypted jobs with a 1 KiB threshold. The main jobs used 256 B, 4 KiB and 64 KiB fields. Tests used private loopback instances without CPU pinning. The earlier [successful-job measurements](Success.md) used a different host environment and workload mix.

Both clients passed standalone and three-primary Cluster tests, including discovery during mirror repair. The four-consumer test completed 400 unique jobs and 100 releases. Tests covered missing decoders, pending-frame reuse, rejected first reservations under memory pressure, lease expiry and stale acknowledgments. Separate PHP processes exchanged encrypted ready and delayed jobs between v0.3.0 and this build in both directions, including a release, retry and dashboard check. This verifies those delivery paths. Upgrade readers first for inspection compatibility.

## Reproduce

Rebuild both summaries offline from the package root with Python 3.10 or newer.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/counters.jsonl "$work/counters.csv"
cmp results/counters.csv "$work/counters.csv"
python3 benchmarks/replication.py results/counter-replica.jsonl "$work/replica.csv" --counters
cmp results/counter-replica.csv "$work/replica.csv"
```

Prepare the [locked Horizon checkout](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use a standalone disposable loopback Redis on 16382 for interoperability. The memory test **flushes the database and script cache** on a separate disposable Redis on 16386. Set `socket` to that instance's private Unix socket. The measured build has source fingerprint `7ee378db03069cf9a23593c7ed6f00959ef3b90bede2f5f7d655fb0bce436888`.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 c5ff423
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
export REDIS_PORT=16382
for client in phpredis predis
do
    export REDIS_CLIENT=$client
    for phase in dense sparse
    do
        prefix=$(php -r 'echo bin2hex(random_bytes(16));')
        producer=.
        worker="$work/v0.3.0"
        if [ "$phase" = dense ]
        then
            producer="$work/v0.3.0"
            worker=.
        fi
        php tests/counter-interop.php "$stock" "$producer" "$prefix" "$phase"
        php tests/counter-interop.php "$stock" "$worker" "$prefix" release
        php tests/counter-interop.php "$stock" "$producer" "$prefix" drain
    done
done
id=$(redis-cli -s "$socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
test -n "$id"
python3 benchmarks/counters.py "$work/counters.jsonl" "$work/counters.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/c5ff423" --run-id "$id"
```

For replication, use the [isolated replica setup](Replication.md#reproduce) with `v0.3.0` and `c5ff423` as the archived revisions. In its final command use `--prior "$work/c5ff423" --current . --counters --unpinned` in place of the earlier revision paths and CPU argument.
