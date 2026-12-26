# Reusing a migrated payload

When a delayed job becomes ready, Horizon needs its payload for `JobsMigrated`. A listener may run another worker before the original worker reserves anything. Redis therefore still chooses the job, assigns the lease and returns the current attempt count. If it returns the same frame, the worker can use the array it just decoded. That saves a second decompression and, for compressed encrypted commands, a second Laravel decrypt and encrypt cycle.

No worker-wide cache, application setting or job change is needed. The wire format and keys are unchanged. IQ3 and deferred event JSON remain optional. The [replication measurements](Replication.md) isolate the earlier batching and packing changes. This change targets CPU and temporary allocation.

## Limits

Only the first frame of a migration is eligible, when there was nothing ahead of it and its stored length is between 256 bytes and 1 MiB. The snapshot expires in the same call to `pop`. Another worker taking the job, a different frame, an empty reservation or a failed migration decode all discard it. On a mismatch the normal decoder still handles body repair, deferral and quarantine. Redis always supplies the selected member and attempt counter.

The worker skips tiny uncompressed frames and payloads that contain PHP references. Listener edits to ordinary arrays are isolated by PHP copy-on-write. If decoding used an encrypter, reuse also requires the same stock Laravel encrypter and unchanged string keys without references. If a listener changes keys, the fresh decode with the new keys can defer the job without consuming its attempt. The event and the reserved job can now expose the same authenticated ciphertext for the same command.

## Results

For encrypted 64 KiB jobs moved one at a time, the worker used **30.5% less PHP CPU per job** than `1cdf5da`. Worker throughput rose 39.7% and throughput including enqueue rose 22.1%. The four cases covered both clients and two input types. The effect shrinks when an existing backlog is ahead of a migrated job or a single call moves many jobs.

The main comparison processed 47,520 jobs across three builds. The 16 immediate cases use Horizon. The 28 delayed cases include releases, queue-only controls and both migration limits. We also include the single-move encrypted subset below.

| Cases | Reference | Jobs/s | PHP CPU/job | Redis CPU/job | Peak PHP heap | Client traffic/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Immediate | v0.3.0 | +12.9% | −12.3% | −6.7% | −19.4% | −5.4% |
| Immediate | 1cdf5da | −1.7% | +0.6% | +1.5% | unchanged | unchanged |
| Delayed and retry | v0.3.0 | +20.2% | −17.3% | −7.4% | −22.5% | −18.6% |
| Delayed and retry | 1cdf5da | +0.6% | −0.9% | +1.4% | unchanged | unchanged |
| Encrypted 64 KiB, single move | v0.3.0 | +28.1% | −24.1% | +4.8% | −35.3% | −21.1% |
| Encrypted 64 KiB, single move | 1cdf5da | +22.1% | −19.5% | −6.4% | −0.03% | unchanged |

Peak PHP heap means the higher of incremental peak usage during enqueue or processing. Changes under 0.01% are shown as unchanged. Immediate throughput exceeded v0.3.0 in 15 of 16 cases. The exception was the encrypted 64 KiB mixed field on Predis, down 2.1%. Compared with `1cdf5da`, median throughput on retries fell 4.1% and the most pronounced decline was the 256-byte plain PhpRedis case at a migration limit of one, down 18.9%.

The [isolated retest](../results/reservations-small.csv) used 200 jobs per batch instead of 60 with all other benchmarks idle. The same PhpRedis case was 0.4% slower, so the full 18.9% loss did not repeat. Across all six small-job cases, median throughput was 1.5% below 1cdf5da and 13.0% above v0.3.0. The [21,600 additional jobs](../results/reservations-small.jsonl) are excluded from the table.

The immediate runs used [PhpRedis](../results/reserved-phpredis.csv) and [Predis](../results/reserved-predis.csv), with [raw PhpRedis](../results/reserved-phpredis.jsonl) and [raw Predis](../results/reserved-predis.jsonl) samples. For [delayed jobs and retries](../results/reservations.csv) the [raw batches](../results/reservations.jsonl) also include the processor phase alone. A worker measurement covers polling, migration, dispatching events, running the handler and acknowledging the job. The full queue measurement adds enqueue. The traffic column adds one dashboard read per job where Horizon is enabled.

Immediate changes compare the median values in each case. Delayed changes use the median of six paired percentages in each case. Summary rows use the median across equally weighted cases. Latency and CPU measurements on the shared development machine vary, especially on small jobs. The immediate and delayed suites overlapped on different logical CPUs and Redis instances. Some test runs overlapped too. Results from earlier [Boat runs](Redis.md) are separate comparisons on different hardware. None of the measurements represents production cross-zone billing.

## Peak PHP heap during decoding

The decoder releases the compressed slice before PHP allocates the expanded payload. The [read-only fixture](../benchmarks/decode-memory.php) checks the exact decoded bytes and measures seven reads of the same plain mixed frame. Each row uses the median increase over heap usage before decoding. Both earlier builds had identical peaks, and the [frame hashes](../results/decode-memory.csv) matched across all three builds.

| Mixed field | Zstd level 3 | LZ4 | Uncompressed |
| --- | ---: | ---: | ---: |
| 4 KiB | −8.0% | −9.4% | unchanged |
| 64 KiB | −7.1% | −22.8% | unchanged |
| 1 MiB | −0.5% | −24.1% | unchanged |
| 4 MiB | −0.1% | −24.2% | unchanged |

A larger allocation elsewhere in the job can still set the worker peak. These numbers describe one decode operation. PHP allocator and process RSS can behave differently.

## Test environment

The local tests used network-isolated Docker containers, PHP 8.4.23, Laravel 13.48.0, Horizon 5.52.0, PhpRedis 6.3.0, Predis 3.8.2, Redis 8.8.0 and LZ4 0.8.2. All queue runs used Zstd level 3, a 1,024-byte threshold and encrypted compression. IQ3 writes, deferred event JSON, pending frame reuse and tag monitoring were disabled for the timings. The functional tests also exercise these options. The [key rotation tests](../tests/transparent.php), [codec tests](../tests/codec-performance.php) and [listener tests](../tests/events.php) cover changing tenants, custom encrypters, referenced keys, a competing consumer and mutation.

Both transports passed the standalone suite, three-primary cluster suite, memory pressure tests and dashboard history checks. The first concurrency run recorded 400 completions but hung during PHP child shutdown. The full suite passed with only the gRPC extension disabled, including 400 unique completions, 100 releases and four consumers. A separate six-node cluster passed planned promotion and primary shutdown tests after replication for both clients. For local isolation the outage test sent `SHUTDOWN NOSAVE` to the verified test primary after `WAIT` instead of signaling it through a Docker socket. This leaves unreplicated write loss and external side effects outside the test.

## Reproduce

Use Python 3.10 or later from the repository root to rebuild the CSVs from the supplied raw data.

```bash
set -eu
work=$(mktemp -d)
for client in phpredis predis
do
    python3 benchmarks/performance.py summarize "results/reserved-$client.jsonl" "$work/$client.csv"
    cmp "results/reserved-$client.csv" "$work/$client.csv"
done
python3 benchmarks/reservations.py results/reservations.jsonl "$work/due.csv"
cmp results/reservations.csv "$work/due.csv"
python3 benchmarks/reservations.py results/reservations-small.jsonl "$work/small.csv" --small
cmp results/reservations-small.csv "$work/small.csv"
```

To measure again on a disposable Linux host, prepare the [locked app](../TESTING.md#prepare-the-test-app), set `$stock` to its absolute path and use available CPU numbers. The standard harness starts its own pinned Redis image and checks the server ID before flushing it. This local run used the same PHP workloads with separate Redis 8.8 containers inside a private network namespace and supplied their verified run IDs to the harness. Ports 16385 and 16419 must be reserved for testing. For the local run PHP used CPUs 4 and 1 respectively, and Redis scheduling was left to Docker.

```bash
set -eu
work=$(mktemp -d)
for rev in v0.3.0 1cdf5da
do
    mkdir "$work/$rev"
    git archive "$rev" src config VERSION | tar -x -C "$work/$rev"
    php -d memory_limit=512M benchmarks/decode-memory.php "$work/$rev" > "$work/$rev-heap.csv"
done
php -d memory_limit=512M benchmarks/decode-memory.php . > "$work/candidate-heap.csv"
for client in phpredis predis
do
    python3 benchmarks/performance.py run "$stock" "$work/v0.3.0" "$work/$client.jsonl" \
        --previous "$work/1cdf5da" --cpu 4 --client "$client" --jobs 60 --reps 6
    python3 benchmarks/performance.py summarize "$work/$client.jsonl" "$work/$client.csv"
done
python3 benchmarks/reservations.py "$work/due.jsonl" "$work/due.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/1cdf5da" --cpu 1
python3 benchmarks/reservations.py "$work/small.jsonl" "$work/small.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/1cdf5da" --cpu 1 --small --jobs 200
```
