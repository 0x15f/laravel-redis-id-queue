# Inline Horizon metrics

These measurements use a separate acknowledgement. [Inline acknowledgement](InlineAck.md) can save one more worker request on shared standalone Redis and moves the timer sample ahead of lease removal.

For short jobs the worker can save one Redis round trip by writing queue and job metrics in the same script as dashboard completion. With this option on, median throughput rose **7.49%** over [the previous build](Completion.md) and **32.79%** over v0.3.0 using the default frame format. The option ships **off** because Horizon will report shorter runtimes.

## When to enable it

Use `ID_QUEUE_INLINE_METRICS=true` on a small worker pool that already writes compact Horizon history. Refresh cached configuration and restart those workers. Send a distinct queue to that pool so its timings can be compared with a control. Check completed jobs, throughput, runtime alerts and the worker count that Horizon selects. To revert, set the flag to `false`, rebuild the configuration cache and restart the workers. Existing jobs and dashboard records need no conversion.

**Runtime changes.** The worker samples Horizon’s stopwatch just before the dashboard completion write. Previously the stopwatch included that write. The difference can matter for sub-millisecond jobs and increases with network latency. A shorter reported runtime can change time-based balancing even if the handler itself takes just as long. Leave this off if the current measurement drives alerts or scaling until you have compared them under load.

For eligible jobs the worker now sends four warm Redis script requests during drain. They poll the queue, record the reservation, acknowledge the job and write dashboard completion with metrics. The previous build sent a fifth request for metrics. This works even if the job has no tags. The queue and job counters, measured indexes and weighted runtime averages still use Horizon’s existing keys. A weak reference to the exact completion event tells the next listener to forget its timer without incrementing the counters twice.

The optimization checks the known Horizon 5.52.0 completion listener and metrics script, listener order, repository types, stopwatch and shared Redis factory. The [tag eligibility checks](Completion.md#what-the-worker-does) still apply. Legacy jobs, failures, retry children, incompatible bindings and missing records keep their existing paths. When a prior empty monitoring set gains members, the worker can fall back to the usual listener. In [Redis Cluster](Cluster.md), all Horizon keys must share the configured hash slot.

**Failure handling.** A key permission rejection before the script starts can use separate requests. An error after a write can leave partial metrics. Redis does not roll back earlier script writes. The driver surfaces these errors without replaying the combined script. A worker can also exit after acknowledgement and before dashboard completion. Keep the [recovery procedure](../OPERATIONS.md) and idempotent handlers in place.

## Heap and timer measurements

The [worker probe](../benchmarks/metrics-heap.php) ran a separate process for each client and flag setting. Each process handled 2,100 encrypted IQ4 jobs with a repetitive 4 KiB field. The probe checked event collection and timer cleanup after every job, then both counters and mean runtimes at each checkpoint. The first 100 jobs warm the process. These [measurements](../results/metrics-heap.csv) cover PHP heap after cycle collection, excluding unused allocator pages and native client allocations.

| Client | Heap off at 2,100 | Heap on at 2,100 | Difference | Mean reported runtime off → on |
| --- | ---: | ---: | ---: | ---: |
| PhpRedis | 21,011,760 B | 21,022,048 B | +10,288 B | 0.360 → 0.205 ms |
| Predis | 21,516,504 B | 21,526,792 B | +10,288 B | 0.330 → 0.206 ms |

All four processes held the same live heap at 600, 1,100, 1,600 and 2,100 completions. This is a short retention check. The runtime column illustrates how much the measurement can move on a trivial handler. Use wall-clock throughput to judge speed.

## What the extra round trip cost

The [main comparison](../results/metrics.csv) covers 20 workloads. Both candidate settings have inline metrics enabled. Both previous builds use separate metrics requests. “Default” means the standard frame writer with compact metadata and encrypted packing off. “IQ4” enables both. Every run uses compact Horizon history and Zstd level 3 with a 1,024-byte threshold and encrypted compression enabled. The 256 B jobs stayed below the compression threshold.

Jobs/s and CPU cover sequential dispatch plus drain. Worker figures isolate drain. CPU and traffic are per job. Lower CPU, traffic and memory values are better. “Tagged, none monitored” means the job has a tag and the monitoring set is empty. “Tagless” means the job has no tags.

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | Worker jobs/s | Worker PHP CPU | Worker Redis CPU | Worker traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +7.49% | −0.86% | −10.10% | +13.32% | −2.30% | −17.58% | −2.10% |
| Default, tagged, none monitored | +7.32% | −1.06% | −9.56% | +12.76% | −1.96% | −16.85% | −2.09% |
| Default, tagless | +9.24% | −0.99% | −13.44% | +16.10% | −3.22% | −18.36% | −2.19% |
| Default, monitored | +4.95% | −0.28% | −10.10% | +12.34% | −2.76% | −17.37% | −2.11% |
| Default, encrypted | +7.49% | −1.06% | −10.68% | +12.34% | −1.31% | −17.58% | −1.76% |
| IQ4, all | +6.50% | −1.81% | −11.01% | +12.53% | −1.68% | −17.00% | −2.49% |
| IQ4, tagged, none monitored | +6.38% | −2.46% | −11.48% | +12.51% | −2.15% | −16.95% | −2.51% |
| IQ4, tagless | +9.13% | −2.49% | −12.23% | +14.71% | −3.93% | −17.79% | −2.54% |
| IQ4, monitored | +6.91% | −1.14% | −9.12% | +11.85% | −0.69% | −16.06% | −2.44% |
| IQ4, encrypted | +4.76% | −0.47% | −10.40% | +10.27% | +0.33% | −16.62% | −2.34% |

Against `a6a2c0f`, both writers were faster in 19 of 20 cases. Median incremental PHP peak and Redis key memory were effectively unchanged. Median total client traffic fell 0.72% with the default writer and 0.90% with IQ4. Most of the CPU savings came from Redis. PHP CPU for draining encrypted jobs with IQ4 rose 0.33% at the median.

### Small encrypted jobs on Predis

The single regression used a 256 B field with one unmonitored tag. The larger repeat reversed the slowdown for both writers. This is a variable result. Keep both measurements when deciding whether to enable the setting. The [256 B repeat](../results/metrics-small-retest.csv), [tagged 4 KiB repeat](../results/metrics-tagged-retest.csv) and [tagless 4 KiB repeat](../results/metrics-retest.csv) each ran 10,000 jobs with the monitoring set empty. They are excluded from the main medians.

| Writer and tags | Batch | Previous jobs/s | Current jobs/s | Jobs/s | Worker PHP CPU | Worker Redis CPU | Jobs/s vs v0.3.0 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, 256 B, one tag | 150 | 911.7 | 896.4 | −1.67% | +13.43% | −9.42% | +34.80% |
| Default, 256 B, one tag | 400 | 942.5 | 1,040.2 | +10.37% | −4.97% | −19.15% | +37.00% |
| Default, 4 KiB, one tag | 100 | 700.9 | 778.7 | +11.10% | +1.03% | −15.35% | +24.83% |
| Default, 4 KiB, one tag | 400 | 742.0 | 801.8 | +8.06% | −5.09% | −19.25% | +28.53% |
| Default, 4 KiB, no tags | 85 | 795.3 | 872.5 | +9.71% | −3.87% | −20.12% | +23.25% |
| Default, 4 KiB, no tags | 400 | 805.2 | 869.7 | +8.01% | −1.24% | −17.09% | +23.80% |
| IQ4, 256 B, one tag | 150 | 851.5 | 827.2 | −2.85% | +0.16% | −16.66% | +24.39% |
| IQ4, 256 B, one tag | 400 | 948.8 | 1,019.2 | +7.42% | −3.52% | −18.14% | +34.23% |
| IQ4, 4 KiB, one tag | 100 | 730.8 | 777.1 | +6.33% | −1.20% | −17.22% | +24.56% |
| IQ4, 4 KiB, one tag | 400 | 743.0 | 804.7 | +8.31% | −4.09% | −18.30% | +29.00% |
| IQ4, 4 KiB, no tags | 85 | 801.3 | 819.2 | +2.23% | +0.95% | −14.19% | +15.72% |
| IQ4, 4 KiB, no tags | 400 | 803.7 | 864.9 | +7.61% | −3.33% | −17.63% | +23.12% |

## Cumulative results since v0.3.0

Both writers were faster in every tested case. Gains ranged from 11.39% to 45.31% for the default writer and 15.39% to 44.44% for IQ4. The 99.99% goal remains unmet. Before enabling IQ4, [upgrade all readers](Metadata.md) and check [encrypted command compatibility](Encryption.md#pack-encrypted-commands). Inline metrics can be used independently.

PHP peak is the larger incremental heap peak of dispatch and drain within a batch. Redis memory measures the sampled keys, including queue and Horizon records before drain, then retained dashboard records, metrics and indexes after drain. Client traffic includes both directions and a full dashboard read per job.

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | PHP peak | Client traffic | Queued memory | Retained memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +32.79% | −18.36% | −27.67% | −13.04% | −7.38% | −0.62% | ≈0% |
| Default, tagged, none monitored | +34.49% | −19.12% | −27.67% | −11.99% | −6.63% | −0.60% | ≈0% |
| Default, tagless | +24.76% | −14.94% | −24.38% | −17.82% | −23.29% | −0.66% | +0.01% |
| Default, monitored | +34.60% | −17.13% | −30.60% | −17.88% | −26.51% | −0.66% | −0.01% |
| Default, encrypted | +25.55% | −14.87% | −27.17% | −22.70% | −6.26% | −0.50% | ≈0% |
| Default, PhpRedis | +33.38% | −20.15% | −27.67% | −16.39% | −6.26% | −0.62% | +0.01% |
| Default, Predis | +32.65% | −15.93% | −27.82% | −11.58% | −46.71% | −0.61% | −0.01% |
| IQ4, all | +31.70% | −16.90% | −28.84% | −13.34% | −39.21% | −27.57% | −22.11% |
| IQ4, tagged, none monitored | +33.04% | −17.54% | −28.84% | −12.68% | −38.79% | −27.67% | −22.43% |
| IQ4, tagless | +23.19% | −13.50% | −22.34% | −17.82% | −45.36% | −14.50% | −12.09% |
| IQ4, monitored | +36.66% | −18.70% | −31.67% | −17.88% | −47.02% | −14.39% | −11.76% |
| IQ4, encrypted | +24.48% | −12.78% | −29.75% | −22.70% | −44.15% | −28.12% | −24.13% |
| IQ4, PhpRedis | +32.44% | −17.54% | −28.07% | −16.39% | −25.93% | −27.57% | −22.11% |
| IQ4, Predis | +28.62% | −15.58% | −29.48% | −12.98% | −58.69% | −27.54% | −22.12% |

### Applying the traffic figures

The table below divides total measured bytes by total jobs in each group. Large payloads carry more weight in the overall byte reduction than they do in the median workload percentage above.

| Input field | v0.3.0 B/job | Default B/job | IQ4 B/job | IQ4 vs v0.3.0 |
| --- | ---: | ---: | ---: | ---: |
| 256 B | 12,390 | 7,755 | 6,147 | −50.39% |
| 4 KiB | 15,675 | 10,663 | 8,286 | −47.14% |
| 64 KiB | 183,131 | 178,496 | 129,114 | −29.50% |
| All jobs | 34,050 | 29,190 | 21,611 | −36.53% |

For example, if 10 TB of cross-zone Redis traffic has this exact mix and already uses v0.3.0, the measured IQ4 ratio implies about 3.65 TB saved. A production estimate needs the actual bytes by client, input, direction and phase, including how often the dashboard reads each job. The [original stock Horizon comparison](../BENCHMARK.md) starts from uncompressed jobs. Applying both percentages to the same baseline would overstate savings.

## Method and compatibility

The [52,000-job matrix](../results/metrics.jsonl) tests PhpRedis and Predis, each with plain and encrypted jobs. Tagged jobs with no monitored tags use 256 B and 4 KiB catalog fields and a 64 KiB mixed field. The 4 KiB catalog case also runs without any job tags and with a monitored tag. Every job declares tries and timeout through PHP attributes and gets its exception limit from a magic getter. The checks verify the decoded command, settings, tags, dashboard contents, monitored job IDs, both throughput counters, measured indexes and exact Redis script counts. The ready list check accepts both 32-character hexadecimal and 22-character base64url IDs. A valid hexadecimal ID can also parse as a JSON number. The recorded results exclude an interrupted run that rejected such an ID.

Five configurations rotate through all five positions. Each percentage uses the median for each configuration within each case, then the median of those percentage changes across the indicated cases. The three repeats are reported separately. Tests ran on a shared macOS host with PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. These are synthetic loopback jobs. The numbers omit production handlers, cross-zone latency, TLS overhead, packet headers and replication.

[Timer tests](../tests/timers.php) check listener overrides, expired history, runtime averaging and timer cleanup. Standalone tests ran with both clients on Laravel 12.78 and 13.48. Three-primary Redis Cluster tests used Laravel 13.48. [History checks](../tests/history.php) exercise monitored and silenced indexes, monitoring changes, expired records, binary tags and different retention periods. [Permission checks](../tests/tag-permissions.php) cover separate ACL selectors, denied membership reads, equal retention and damaged monitoring and metrics indexes. Tests also covered memory pressure, receipt replay and mixed-process encrypted dispatch, release and drain with v0.3.0 and `a6a2c0f`.

## Reproduce

Rebuild the four benchmark CSV files from the recorded batches with Python 3.10 or later.

```bash
set -eu
work=$(mktemp -d)
for mode in metrics metrics-retest metrics-tagged-retest metrics-small-retest
do
    python3 benchmarks/counters.py "results/$mode.jsonl" "$work/$mode.csv" "--$mode"
    cmp "results/$mode.csv" "$work/$mode.csv"
done
```

For a fresh run, use the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. The driver fingerprint is `7262da1c114cbea404f3ea66cd834d4042754e23dc399cebbc4d154bb236a576`. Run from a checkout with the comparison commits.

**These benchmarks clear database 0 and the Redis script cache.** Start a dedicated disposable loopback Redis on port 16386 with a private Unix socket. Set `jobs_socket` to that socket and run in Bash.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 a6a2c0f
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
for mode in metrics metrics-retest metrics-tagged-retest metrics-small-retest
do
    python3 benchmarks/counters.py "$work/$mode.jsonl" "$work/$mode.csv" "--$mode" \
        --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/a6a2c0f" --run-id "$id"
done
```

For the memory check use a separate disposable instance on port 16382. The probe writes synthetic jobs under a random prefix and leaves the dashboard history on that instance.

```bash
set -eu
echo 'client,inline,jobs,heap_B,peak_B,mean_runtime_ms'
for client in phpredis predis; do
    for flag in off on; do
        REDIS_PORT=16382 REDIS_CLIENT=$client php -d opcache.enable_cli=0 benchmarks/metrics-heap.php "$stock" "$flag"
    done
done
```
