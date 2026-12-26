# Lower worker memory during Horizon migrations

Horizon marks a batch of delayed or expired jobs as pending before the worker reserves the next job. On a busy queue, building all those event payloads at once can dominate the worker's memory use. With `ID_QUEUE_LAZY_MIGRATIONS=true`, the standard Horizon listener can update existing jobs from three fields. On the 16 delayed workloads here, **median worker peak heap fell 70.39%** and PHP CPU during drain fell 12.35% against `d948c42` with the same writer. Queue throughput rose 6.12%. This option is off by default.

For the 64 KiB encrypted catalog job on PhpRedis, the worker used 4,264,880 extra bytes per batch before the change and 724,328 after it. Processing just the worker side went from 271 to 327 jobs/s. Including dispatch, it went from 175 to 196 jobs/s. The PHP CPU cost of processing each job fell from 2,825 to 2,211 µs. This case had slowed in the [previous dispatch test](DelayedPush.md). These figures come from a fresh matched comparison with the stock migration listener.

## Effect of lazy migrations alone

Each pair compares `d948c42` with the new build using the same writer options. “Faster drains” counts cases with higher worker throughput. The jobs/s and PHP peak columns include dispatch. The percentage changes are medians across workloads. Negative values mean a decrease.

### Standard writer with inline push

| Input | Faster drains | Drain/s | Worker PHP CPU | Worker Redis CPU | Worker peak | Worker traffic | Jobs/s | PHP peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 13/16 | +7.66% | −12.35% | −1.07% | −70.39% | ≈0% | +6.12% | −70.39% |
| 256 B | 2/4 | +0.36% | +3.29% | +0.25% | ≈0% | ≈0% | −0.66% | ≈0% |
| 4 KiB | 3/4 | +4.25% | −8.12% | −1.11% | −75.03% | ≈0% | +4.28% | −75.03% |
| 64 KiB | 8/8 | +16.12% | −15.32% | −1.46% | −76.58% | ≈0% | +8.09% | −76.58% |
| No tags | 7/8 | +7.66% | −12.75% | −1.07% | −81.46% | ≈0% | +8.02% | −81.46% |
| Unmonitored tag | 6/8 | +7.92% | −9.61% | −1.03% | −32.86% | ≈0% | +3.88% | −32.86% |
| Encrypted | 7/8 | +16.12% | −17.62% | −1.35% | −68.17% | ≈0% | +8.09% | −68.17% |
| Encrypted 64 KiB | 4/4 | +17.30% | −19.70% | −1.46% | −74.36% | ≈0% | +10.30% | −74.36% |
| Plain | 6/8 | +5.61% | −9.61% | −0.53% | −74.27% | ≈0% | +4.26% | −74.27% |
| PhpRedis | 7/8 | +9.79% | −12.64% | −1.49% | −70.90% | ≈0% | +6.75% | −70.90% |
| Predis | 6/8 | +5.61% | −11.32% | −0.24% | −70.39% | ≈0% | +3.78% | −70.39% |

Thirteen of the 16 cases improved in total throughput. The slowest change was −3.51% for a 256 B plain job on Predis. Small jobs had no measurable benefit in peak memory. In this test both clients had zero monitored tags. “No tags” jobs have no tags at all. “Unmonitored tag” jobs each have a tag.

### Tuned writer with the migration window and lazy events

| Input | Faster drains | Drain/s | Worker PHP CPU | Worker Redis CPU | Worker peak | Worker traffic | Jobs/s | PHP peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 10/16 | +1.84% | −1.15% | +0.56% | −54.13% | ≈0% | +0.49% | −54.13% |
| 256 B | 2/4 | −0.39% | +0.41% | +0.26% | ≈0% | ≈0% | −1.76% | ≈0% |
| 4 KiB | 3/4 | +4.50% | −8.60% | −0.73% | −80.40% | +0.01% | +4.13% | −80.40% |
| 64 KiB | 5/8 | +6.98% | −8.36% | +4.08% | −54.13% | ≈0% | +3.57% | −54.13% |
| No tags | 6/8 | +4.50% | −8.60% | +0.87% | −76.73% | ≈0% | +4.12% | −76.73% |
| Unmonitored tag | 4/8 | −0.39% | +0.41% | +0.40% | −18.37% | ≈0% | −1.76% | −18.37% |
| Encrypted | 7/8 | +10.18% | −14.20% | +0.40% | −54.13% | ≈0% | +5.71% | −54.13% |
| Encrypted 64 KiB | 4/4 | +13.24% | −17.06% | +4.46% | −54.13% | ≈0% | +7.95% | −54.13% |
| Plain | 3/8 | −1.48% | −0.53% | +0.87% | −55.65% | ≈0% | −1.75% | −55.65% |
| PhpRedis | 4/8 | +2.37% | −4.39% | +0.93% | −54.13% | ≈0% | +1.80% | −54.13% |
| Predis | 6/8 | +1.84% | −1.15% | +0.34% | −54.13% | ≈0% | +0.49% | −54.13% |

With the other options already enabled, the main benefit was memory. Eight cases improved in total throughput. Changes ranged from −9.75% to +9.96%. The largest drop was for a plain mixed 64 KiB field on Predis. The median gain for encrypted 64 KiB jobs was 7.95%. For workloads dominated by plain mixed jobs, test latency before rollout.

## Cumulative change from v0.3.0

These comparisons include previous optimizations. “Faster” counts cases with higher enqueue and drain throughput. The traffic figure includes one dashboard read per job. Queued and retained are Redis key memory before and after processing.

### Standard configuration

| Input | Faster | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued | Retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 16/16 | +32.09% | −22.46% | −25.22% | −76.16% | −21.38% | −0.36% | −0.01% |
| 256 B | 4/4 | +29.72% | −13.32% | −26.18% | −30.15% | −36.10% | −0.77% | −0.02% |
| 4 KiB | 4/4 | +27.17% | −20.05% | −24.04% | −78.87% | −32.61% | −0.61% | −0.01% |
| 64 KiB | 8/8 | +39.14% | −31.10% | −25.71% | −80.55% | −21.38% | −0.08% | ≈0% |
| No tags | 8/8 | +35.35% | −26.22% | −24.65% | −83.63% | −23.93% | −0.36% | ≈0% |
| Unmonitored tag | 8/8 | +30.85% | −22.05% | −25.80% | −52.64% | −21.38% | −0.39% | −0.01% |
| Encrypted | 8/8 | +30.01% | −22.05% | −25.22% | −74.55% | −21.38% | −0.27% | ≈0% |
| Encrypted 64 KiB | 4/4 | +34.16% | −25.20% | −26.10% | −79.15% | −21.38% | −0.06% | ≈0% |
| Plain | 8/8 | +39.08% | −28.14% | −25.18% | −78.56% | −22.13% | −0.52% | −0.01% |
| PhpRedis | 8/8 | +35.91% | −23.48% | −24.99% | −76.47% | −19.58% | −0.32% | ≈0% |
| Predis | 8/8 | +30.85% | −20.87% | −25.62% | −75.95% | −39.18% | −0.36% | −0.01% |

### Tuned configuration

| Input | Faster | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued | Retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 16/16 | +43.35% | −23.81% | −35.17% | −71.78% | −57.42% | −33.69% | −26.84% |
| 256 B | 4/4 | +43.76% | −14.42% | −36.87% | −30.24% | −51.91% | −38.87% | −29.47% |
| 4 KiB | 4/4 | +38.27% | −18.94% | −34.15% | −82.05% | −59.58% | −20.03% | −16.11% |
| 64 KiB | 8/8 | +43.81% | −33.08% | −32.54% | −71.78% | −54.78% | −22.56% | −21.44% |
| No tags | 8/8 | +39.77% | −25.70% | −33.47% | −82.05% | −58.89% | −20.03% | −16.11% |
| Unmonitored tag | 8/8 | +43.76% | −23.81% | −36.87% | −47.42% | −49.93% | −38.87% | −29.47% |
| Encrypted | 8/8 | +40.40% | −23.66% | −36.77% | −71.78% | −62.71% | −38.03% | −33.15% |
| Encrypted 64 KiB | 4/4 | +39.77% | −26.89% | −36.34% | −71.78% | −62.71% | −45.84% | −44.74% |
| Plain | 8/8 | +47.21% | −30.72% | −32.23% | −72.42% | −37.77% | −6.01% | −4.40% |
| PhpRedis | 8/8 | +43.82% | −23.81% | −35.28% | −71.78% | −39.31% | −33.69% | −26.82% |
| Predis | 8/8 | +41.78% | −22.15% | −35.17% | −71.78% | −64.82% | −33.70% | −26.84% |

The tuned build increased throughput by 35.79% to 72.94% against v0.3.0. Median throughput including the dashboard read improved 37.87%. Traffic fell 31.39% to 69.33%. The 90% traffic and 99.99% improvement goals remain unmet. Between the two current builds, the tuned settings increased median PHP peak heap for large jobs by 38.85% while reducing their median traffic by 37.55%. Consider the standard configuration if memory is the tighter constraint.

Lazy migrations by themselves do not reduce cross-zone traffic. The cumulative gains reflect other options, including inline push, packing and the migration window. Across all delayed samples, v0.3.0 transferred 387,386,474 bytes, the standard build transferred 293,936,612 and the tuned build transferred 182,273,174. For **10 TB on v0.3.0** with exactly this mix and all three phases crossing zones, the two estimates are 7.59 TB and 4.71 TB. This calculation weights by actual bytes. It excludes replication and transport overhead. Measure your traffic mix separately.

## Immediate controls

The 6,480 immediate jobs did not trigger a migration. Against `d948c42`, median throughput changed by −0.80% across 12 workloads. Five were faster. Individual results ranged from −7.36% to +7.22%. Median PHP CPU changed by −0.16%, Redis CPU by +1.77%, and peak heap and traffic by less than 0.01%. With three rotations per case, these results give little evidence of a benefit for immediate queues.

Against v0.3.0, the standard build was faster in all 12 immediate workloads. Median throughput was up 33.05%, PHP CPU fell 21.81%, Redis CPU fell 26.18%, peak heap fell 2.79% and traffic fell 26.16%. These improvements come from earlier changes.

## Compatibility checks

The local suite passed on Laravel 12.78 and 13.48 with Horizon 5.52, PhpRedis and Predis. Both clients passed three-primary Redis Cluster runs, dashboard history and migration checks, permission failures, memory pressure and missing LZ4 decoder recovery. Separate producer and worker processes exchanged immediate and delayed jobs in both directions with v0.3.0 in the original format and with `d948c42` in both the original and IQ4 formats. Workers also released and retried a job. Production rollout still requires a workload-specific canary. Local testing covered PHP 8.5.13 only. The PHP 8.4 binary could not load its Net-SNMP dependency.

## When to enable it

Set `ID_QUEUE_LAZY_MIGRATIONS=true` for connections managed by the [rollout](Migration.md), or set `'lazy_migrations' => true` on a manual `horizon-id` connection. Refresh cached configuration, restart long-running workers and check `php artisan id-queue:check redis` with your connection name. The output shows the configured PHP capability. The worker checks the actual listeners at migration time. To roll back, disable the option, refresh the configuration and restart workers. The change needs no new queue format, job edits or data migration.

Try this on PHP 8.4+ when Horizon moves groups of due jobs or expired reservations and the worker uses a lot of memory. The dashboard must use compact storage. A single job follows the old path. So do jobs with an expanded frame size below 4,096 bytes. For queues with small jobs only, the listener checks can cost more CPU than they save.

* [Lazy events](Worker.md) defer the raw JSON string. This option can also avoid retaining a decoded array for each large migrated job. It works independently of lazy events.
* [The migration window](MigrationWindow.md) can reduce worker traffic by holding encoded frames across polls. It uses additional memory and CPU. Lazy migrations alone retain the frames only for the migration event. The two options can run together.
* [Inline push](InlinePush.md) requires a shared standalone database. Lazy migrations require no combined queue and dashboard write. They also work on Redis Cluster, where the keys can live on different primaries.

### What happens during a migration

1. Redis sends the same frames and attempt counts as before. The first job keeps its existing same-poll reuse path if eligible. A worker still has to win a reservation to execute a job.
2. For the remaining eligible frames, the [codec](../src/Codec.php) checks the outer frame, decodes the metadata and validates JSON compatibility. For compressed encrypted commands, Laravel authenticates and decrypts the compressed envelope. The driver decompresses and validates the inner frame. With Laravel's standard encrypter it can skip re-encrypting the entire command for this event. A custom encrypter or shared references keep the full decoded payload.
3. The [event](../src/MigrationPayload.php) holds the original encoded frame for a deferred payload. A weak map associates each deferred payload with the ID, attempt count and dispatch timestamp. The [dashboard repository](../src/DashboardRepository.php) uses those fields to update the existing record. The Redis script still checks the dispatch timestamp, previous attempt and terminal status.
4. If history is missing, the normal restoration path reads the full event. This can decode the frame a second time, using the currently available application keys. A reservation independently checks the actual body returned or verified by Redis. The event never contains an executable substitute for the job.

### Limits and failure modes

The worker checks the standard Laravel dispatcher, the listener list and the source of Horizon 5.52's `MarkJobsAsMigrated`. Adding a listener, registering a wildcard, binding a replacement or upgrading to an unrecognized implementation can disable the shortcut. The shortcut is disabled when Laravel defers events, when the listener or repository has a registered container extender, or when the repository is not the shared compact implementation. Reading a property of a deferred payload triggers normal decoding. Leave the option off if application code intercepts these objects using casts or reflection, changes encryption keys during event dispatch or depends on eager initialization.

Missing history can cost extra CPU. Corrupt jobs and missing decoders still follow the normal [recovery path](Storage.md). A queue migration and a dashboard update are separate writes. Crashes can leave stale history and delivery remains at least once. Keep production handlers idempotent.

## Measurement method

The [harness](../benchmarks/lazy-migrations.py) uses 16 delayed workloads, five configurations and five rotations. Each 60-job batch uses one worker and a migration limit of 100. The 400 [raw batches](../results/lazy-migrations.jsonl) contain 24,000 measured jobs. Each configuration occupies every position once. The [CSV](../results/lazy-migrations.csv) reports medians per case. Summary percentages give each case equal weight. These runs use local macOS, PHP 8.5.13, Laravel 13.48, unmodified Horizon 5.52, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2.

All configurations use compact history, Zstd level 3, a 1,024-byte compression threshold and encrypted compression. The four configurations after v0.3.0 use inline push. The standard pair uses the original frame format. The tuned pair also enables compact metadata, encrypted packing, sparse counters, lazy dispatch, lazy events, the migration window and inline metrics and omits raw dashboard timestamps. [Check reader and listener compatibility](DelayedPush.md#how-the-comparison-was-run) before enabling that combination. In each pair, the previous build is `d948c42`. The current build enables lazy migrations.

Each job is scheduled with `later(0)`. Job data ranges from 256 B to 64 KiB before serialization. No tags were monitored. Some jobs have no tags and others carry a tag. Only the standard migration listener was registered. A custom observer would change the path being tested. The harness verifies the job hashes, scheduled queue membership, stored body equality, dashboard delay transition, one first-attempt reservation per job, completion indexes, metrics, timer cleanup and the full dashboard view. Jobs with equal deadlines can run in any order.

Worker CPU and peak measure drain only. Total CPU and jobs/s cover dispatch and drain. PHP peak means incremental heap above the start of each batch phase, taking the larger of dispatch and drain for the total. It excludes process RSS. Queued and retained memory use Redis key sizes before and after processing. Traffic includes requests and replies during dispatch, drain and one full dashboard read per job. Replication, TLS, network headers, cross-zone latency and real handler costs are outside these tests. Timing on shared hardware varies.

The [immediate controls](../results/lazy-immediate.csv) use three rotations on the baseline and both standard builds, with 60 jobs per batch. The [raw samples](../results/lazy-immediate.jsonl) also verify the absence of a migration delay field. A separate exploratory run preceded the checks for deferred events and container extenders. It is excluded from these results.

## Reproduce

Replay from the package root with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/lazy-migrations.py results/lazy-migrations.jsonl "$work/replay.csv"
cmp results/lazy-migrations.csv "$work/replay.csv"
python3 benchmarks/lazy-migrations.py results/lazy-immediate.jsonl "$work/controls.csv" --immediate
cmp results/lazy-immediate.csv "$work/controls.csv"
```

For a live run use the [Testbench checkout](../TESTING.md#prepare-the-test-app) with PHP 8.4+ and the matching Git history. Start a disposable Redis process on loopback port 16386 with a private Unix socket. Set `stock` to the Horizon checkout and `jobs_socket` to that socket. **The benchmark clears database 0 and all cached scripts.**

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 d948c42; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/lazy-migrations.py "$work/raw.jsonl" "$work/live.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/d948c42" --run-id "$id"
python3 benchmarks/lazy-migrations.py "$work/immediate.jsonl" "$work/immediate.csv" --immediate \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/d948c42" --run-id "$id"
```
