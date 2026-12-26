# Reuse delayed job frames across Horizon reservations

When one worker processes several jobs that became ready together, it can avoid downloading each job body twice. In the 16 delayed Horizon cases with a migration limit of 100, **median worker traffic fell 29.25%** against `9d7dfd7`. That includes both requests and replies. Total traffic including dispatch and a full dashboard read per job fell 13.39%. Peak worker heap rose 16.97% and throughput fell 1.18%. The option is off by default.

## When to use it

Try the window if large delayed jobs often come due together and a single worker processes several in quick succession. For workers sending traffic across availability zones, measure bytes in each direction and Redis CPU. Leave this off for immediate jobs, slow handlers, a migration limit of one, high worker contention or tight memory budgets. These workloads can pay for predictions they rarely use.

Set `ID_QUEUE_MIGRATION_WINDOW=true` for connections managed by the rollout, or set `'migration_window' => true` on a `horizon-id` connection. Refresh cached configuration and restart workers. Check `php artisan id-queue:check redis` with your actual queue connection name. The `migration_window` field reports the configured Horizon setting. To roll back, disable it and repeat the configuration refresh and worker restart. The option changes no job classes, queue frames, Redis keys, attempts or reader requirements. The stock JSON path and `redis-id` queues do not use it.

### How the worker chooses a frame

1. A poll moves due jobs to the ready list. Horizon receives their encoded frames for the migration event. The first reservation can already [reuse its own frame](Reservations.md) if there was no ready backlog.
2. The [migration window](../src/MigrationWindow.php) keeps a consecutive sequence of later frames on that connection. It stops at 100 entries, 1 MiB of frame bytes, or the first frame shorter than 1 KiB or too large to fit. Later chunks can join within the original limits. There is no additional reservation or prefetch from Redis.
3. On the next eligible poll, the worker supplies the length and SHA-1 digest of its predicted frame. The [reservation script](../src/Store.php) reads the actual head and checks the stored body before omitting it from the reply. Redis always supplies the member and attempt count and records the lease. An unexpected body comes back in full, so another worker taking a job cannot make this worker execute a cached job out of order.
4. The worker decodes each later reservation from its wire bytes, including checking the current application key for encrypted jobs. It retains no decoded job or encryption key in the window. Plain jobs remain plain inside their encoded frames. A checksum is a transfer optimization for a trusted Redis store. It provides no authentication.

The window is eligible for two seconds from creation, measured with a monotonic clock. Expiration is checked on access. An idle process can hold the encoded bytes until its next poll or until the queue's codec is released. Budget up to 1 MiB plus PHP bookkeeping per active queue connection per worker. A different resolved queue or Redis connection, an empty reservation or a mismatched prediction discards the window. A failed prediction costs extra request bytes. Computing digests costs CPU on both sides.

## Results against the previous build

The [main test](../results/migration-window.csv) ran 14,040 jobs and 16,200 attempts. The first eight rows pair PhpRedis and Predis on the same payload and use a migration limit of 100. Those 16 cases are the delayed Horizon group. The last three rows are controls. Worker metrics include migration, reservation, handling, acknowledgement and Horizon writes. Positive numbers mean the metric increased.

| Input | Redis reply | Worker traffic | Total traffic | Worker PHP CPU | Worker Redis CPU | Worker peak | Drain/s | Jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 B catalog plain | ≈0% | ≈0% | ≈0% | +1.27% | +0.71% | ≈0% | −1.43% | −1.30% |
| 256 B catalog encrypted | −48.44% | −30.08% | −13.69% | +2.46% | +0.30% | +27.60% | −0.67% | −0.30% |
| 4 KiB catalog plain | −48.28% | −28.41% | −13.08% | +1.29% | +0.81% | +7.86% | −1.16% | −2.30% |
| 4 KiB catalog encrypted | −48.93% | −36.46% | −15.85% | +1.12% | +1.79% | +15.57% | −1.63% | −1.45% |
| 64 KiB catalog plain | −49.37% | −44.48% | −18.30% | +0.14% | −3.14% | +6.55% | +1.53% | +6.12% |
| 64 KiB catalog encrypted | −49.46% | −46.59% | −18.91% | +2.27% | +8.38% | +18.21% | −3.88% | −2.04% |
| 64 KiB mixed plain | −27.70% | −26.93% | −10.82% | +4.33% | +4.49% | +20.68% | −3.92% | −2.36% |
| 64 KiB mixed encrypted | −15.12% | −14.87% | −5.95% | −0.20% | +1.77% | +22.29% | +0.06% | +0.10% |
| All delayed Horizon batches | −48.36% | −29.25% | −13.39% | +1.17% | +1.63% | +16.97% | −1.56% | −1.18% |
| Large | −38.53% | −35.71% | −14.56% | +0.95% | +3.15% | +19.41% | −1.87% | −0.72% |
| Encrypted | −48.68% | −33.27% | −14.77% | +1.17% | +1.79% | +20.25% | −1.56% | −1.18% |
| One per move | ≈0% | ≈0% | ≈0% | +0.23% | +0.12% | ≈0% | −0.23% | −1.81% |
| Release and retry | ≈0% | ≈0% | ≈0% | +0.64% | +0.94% | ≈0% | −0.61% | −0.68% |
| Queue only | ≈0% | ≈0% | ≈0% | +0.02% | +2.18% | ≈0% | −0.74% | −0.19% |

For a 64 KiB encrypted catalog job on PhpRedis, worker traffic went from 30,906 to 16,508 bytes. Total traffic went from 76,149 to 61,751 bytes. Larger mixed frames exhausted the byte budget sooner. The plain 256 B jobs had frames below the cutoff. The encrypted 256 B jobs had enough envelope overhead to qualify.

The release test released each job once. Limits of one and 100 both saw little traffic change in that workload. The queue-only control does not publish migration events. Across the 16 delayed Horizon batch cases, five improved in total throughput. Redis CPU during drain rose in 12 and increased by up to 11.23%.

### Example for 10 TB of cross-zone traffic

Combining the actual byte counts across the 16 delayed Horizon batch cases weights larger transfers more heavily. The previous build sent 218,361,602 bytes and the new build sent 196,149,980 bytes across dispatch, drain and one dashboard read per job. For exactly that mix, 10 TB on the previous build would become about **8.98 TB**. If only the worker link crosses zones and that link alone accounts for 10 TB, the equivalent estimate is **7.49 TB**. These ratios exclude replication, network headers and TLS. Apply them only to the affected delayed jobs and matching configurations.

## Combining the window with lazy Horizon events

The [second experiment](../results/migration-lazy.csv) ran 7,680 jobs on the same candidate. It used 64 KiB catalog and mixed jobs, plain and encrypted, on both clients. All cases used a migration limit of 100. Eager means the two options were off. Window enables frame reuse. Lazy enables [deferred Horizon event JSON](Worker.md) on PHP 8.4+. Both enables the two options together. The listeners in this test used metadata.

| From → to | Worker traffic | Total traffic | Worker PHP CPU | Worker Redis CPU | Worker peak | Drain/s | Jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| eager → window | −35.71% | −14.56% | +0.86% | +2.07% | +19.41% | −1.52% | −0.11% |
| eager → lazy | ≈0% | ≈0% | −10.67% | +0.88% | −45.61% | +4.79% | +4.12% |
| lazy → both | −35.71% | −14.56% | +1.22% | +1.49% | +35.79% | −1.18% | +0.03% |
| window → both | ≈0% | ≈0% | −9.84% | +1.11% | −38.18% | +4.64% | +1.48% |
| eager → both | −35.71% | −14.56% | −7.82% | +3.00% | −26.19% | +2.23% | +1.85% |

**If memory is the priority**, lazy events alone had the lowest median worker peak. Adding the window to lazy events increased peak worker heap by 35.79% while reducing worker traffic by 35.71%. Against both settings off, enabling both reduced peak heap in all eight cases and increased total throughput in five. The slowest change was −4.51% for PhpRedis with encrypted catalog fields. Lazy events can lose their benefit when listeners read raw JSON. Array casts of uninitialized lazy payloads can omit the raw value.

## Results against v0.3.0

All versions used Zstd level 3 with a 1,024-byte threshold, encrypted compression and the existing frame writer. Horizon cases used compact dashboard storage. The main experiment kept lazy events, inline push, inline metrics and encrypted packing off. These totals include earlier optimizations.

| Input | Jobs/s | PHP CPU | Redis CPU | PHP peak | Worker traffic | Total traffic | Worker peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 26 cases | +15.58% | −16.02% | −9.23% | −5.24% | −46.94% | −19.50% | −6.23% |
| All delayed Horizon batches | +14.00% | −14.84% | −10.82% | −4.97% | −43.39% | −18.99% | −4.97% |
| Large | +17.69% | −20.44% | −6.08% | −3.69% | −40.51% | −17.54% | −3.69% |
| Encrypted | +13.50% | −13.05% | −11.01% | −5.15% | −44.15% | −19.10% | −5.15% |
| One per move | +23.37% | −31.92% | +8.91% | −33.81% | −50.71% | −21.08% | −42.19% |
| Release and retry | +10.16% | −11.40% | −7.80% | −15.43% | −30.02% | −23.25% | −15.43% |
| Queue only | +28.36% | −23.19% | −18.68% | +0.04% | −5.57% | −3.40% | −6.23% |

Total throughput rose in all 26 cases, by 5.14% to 30.82%. Total traffic fell 0.61% to 54.87%. Peak worker heap grew in two cases, by up to 4.74%. The 90% traffic and 99.99% improvement goals remain unmet. A 99.99% reduction would leave less than one byte per job on the small plain PhpRedis case. A lossless worker still has to receive complete, previously unseen job data.

## Method and checks

The [main samples](../results/migration-window.jsonl) rotate three builds through three positions. The [event samples](../results/migration-lazy.jsonl) rotate four settings through four positions. Each batch processes 60 jobs. For each workload we compare the median for each variant, then take the median percentage change across workloads. CPU and traffic are per completed job. PHP heap means incremental peak within a batch. Total jobs/s uses sequential enqueue and drain time. Total PHP peak uses the larger of those two phases. Total traffic includes a full read of each Horizon job. The dashboard read is excluded from throughput.

Measurements ran on shared macOS loopback with PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. No tags were monitored. The harness checks handlers, attempts, events, history, timers and empty queues. Timing differences on this host can be noise. A single benchmark worker cannot establish production hit rates or latency under contention.

[Integration tests](../tests/migration-window.php) on Laravel 12.78 and 13.48 exercised transfer counts, multi-chunk moves, competing workers, listener mutation, changed attempts, key rotation, same-length corruption, queue isolation, expiry and limits. Both clients also passed [three-primary Cluster checks](../tests/cluster.php) on Laravel 13 with encrypted jobs and mirror recovery. The suite covered permission and memory pressure failures and mixed-version exchanges with compatible writers.

## Reproduce

Rebuild the recorded CSVs offline from the package root with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/migration-window.py results/migration-window.jsonl "$work/migration-window.csv"
cmp results/migration-window.csv "$work/migration-window.csv"
python3 benchmarks/migration-window.py results/migration-lazy.jsonl "$work/migration-lazy.csv" --lazy-events
cmp results/migration-lazy.csv "$work/migration-lazy.csv"
```

For live runs, prepare the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use PHP 8.4+ for the event comparison and the measured source fingerprint `19d215260c56c0d7658ffc8796a381c3cbbf60da22fae4308f5c8f19328ce85d`. **These commands clear database 0 and the script cache.** Use a dedicated disposable loopback Redis instance on port 16386 and set `jobs_socket` to its private socket.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 9d7dfd7
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/migration-window.py "$work/main.jsonl" "$work/main.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/9d7dfd7" --run-id "$id"
python3 benchmarks/migration-window.py "$work/lazy.jsonl" "$work/lazy.csv" \
    --horizon "$stock" --run-id "$id" --lazy-events
```
