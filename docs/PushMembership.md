# Checking monitored tags during Horizon enqueue

When Horizon monitored at least one tag, this change improved median enqueue throughput by **28.85%** over `f29af42`. Enqueue and drain together ran **8.32%** faster. All 20 workloads with monitoring active improved, including jobs that matched nothing. With tags on the job and an empty monitoring set, median throughput fell **1.02%**.

The biggest bandwidth gain came from avoiding a list of 128 unrelated watched tags. In those four cases, Redis replies during enqueue shrank from 2,718 to 4 bytes per push. After counting request bytes, drain and dashboard reads, the median saving was **28.00%**. With a single watched tag the same change saved less than 1% overall. For jobs with many tags it can increase traffic.

## When to enable it

Use [inline push](InlinePush.md#when-to-enable-it) with compact history, a stable shared standalone Redis database, and the stock Horizon 5.52.0 listeners. Set `ID_QUEUE_INLINE_PUSH=true` at boot, refresh cached configuration and restart producers. The default is off. Existing inline push users get this change on upgrade. The membership check changes no queue keys, job code, stored formats or decoder requirements. Cluster continues to use the separate writes and ordinary lookup.

The first push that encounters a populated monitoring set still uses Horizon’s lookup. On subsequent eligible pushes the [enqueue script](../src/InlinePush.php) checks the current set size after inserting the job. For a populated set it tests each job tag with `SISMEMBER` and returns matching positions in one integer. The [first synchronous listener](../src/InlinePushTags.php) uses those positions to preserve the original order, keys and duplicates. It still calls Horizon’s `add` for matches. A producer remembers only whether to send tags next time. It never treats an earlier match as current.

| Job or monitoring state | What the producer does |
| --- | --- |
| No tags | Skip monitoring entirely. |
| Empty monitoring set | Use the [empty-set check](PushTags.md). Stop sending tags on later pushes until the set becomes populated again. |
| 1–16 strings, up to 256 bytes each and 512 bytes total | Send the tags on a warmed connection with active monitoring. Use a separate lookup on the first positive set count. |
| More bytes, references or 17–32 tags | Use the ordinary lookup for populated sets. |
| A non-string, a tag over 256 bytes or more than 32 tags | Leave the read to Horizon. |

### Trade-offs

- **Timing.** An eligible push observes the set at insertion. Another client can change monitoring before the listener runs. An operator starting monitoring in that interval can miss the per-tag index for that push. Stopping monitoring in that interval can still leave an entry. [Completion](Completion.md) makes an independent decision. Disable inline push and restart producers if you need the original observation time.
- **Privacy and traffic.** Job tags travel as Redis arguments, including when the job command is encrypted. Keep secrets out of tags. Sending many labels to check against one watched tag can increase traffic. Long-lived producers benefit more than a process that publishes a single job.
- **Recovery.** Tag index writes are still separate. A crash or failed index write can leave an accepted job without a tag index. A denied `SCARD` or `SISMEMBER` falls back to the ordinary lookup without replaying the insertion. The next 16 eligible pushes omit the extra key. A Redis permission rejection before the script starts can use [separate writes](InlinePush.md). The driver never retries an ambiguous publication.
- **Custom listeners.** An earlier observer, a wrapped listener, a changed tag list on a membership check, a different connection or prefix, deferred dispatch and repeated dispatch all use a fresh lookup. The result is scoped to a single synchronous event.

## Change from f29af42

Both builds used the same writer settings. The [main CSV](../results/push-membership.csv) includes all client, encryption, size and delay combinations. Each job carried one tag except in the tagless controls. Positive percentages mean an increase in the named metric.

| Workloads | Cases | Pushes/s | Enqueue PHP CPU | Enqueue Redis CPU | Enqueue traffic | Jobs/s | Total traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Active monitoring | 20 | +28.85% | −7.06% | −30.57% | −0.96% | +8.32% | −0.28% |
| Matching watch | 12 | +25.18% | −5.88% | −29.46% | −0.96% | +7.71% | −0.27% |
| One unrelated watch | 4 | +33.73% | −7.80% | −41.86% | −0.82% | +10.22% | −0.23% |
| 128 unrelated watches | 4 | +50.65% | −23.37% | −43.66% | −56.78% | +15.45% | −28.00% |
| Encrypted, active monitoring | 10 | +26.59% | −5.91% | −30.57% | −0.94% | +7.62% | −0.24% |
| Empty set, tagged jobs | 16 | −1.16% | +2.00% | +0.73% | ≈0% | −1.02% | ≈0% |
| No tags | 8 | +0.75% | −0.36% | −1.69% | ≈0% | +2.61% | ≈0% |
| All workloads | 44 | +4.88% | −2.86% | −4.72% | −0.02% | +4.90% | −0.02% |

Across 7,200 warmed enqueues per build with active monitoring, separate `SMEMBERS` calls fell from 7,200 to zero. Redis executed 7,200 set counts and 7,200 membership checks inside the new script. Enqueue plus drain used 3.51% less PHP CPU and 11.45% less Redis CPU at the median for those workloads. Peak PHP heap fell 0.01%. The four 128-tag workloads used 13.35% less peak heap during enqueue and 2.51% less across both phases. Redis stored the same records.

Across all workloads 32 of 44 were faster, with median PHP CPU down 1.92% and Redis CPU down 2.78%. The 32 inputs from the [previous report](PushTags.md) improved by 1.70% in jobs/s and used 1.11% less PHP CPU. The 12 added inputs include delayed monitored jobs and two nonmatching watch lists.

### Rechecking the largest slowdown

The main matrix had only three orders for 64 KiB inputs. A plain Predis job carrying one tag with an empty monitoring set ran 10.28% slower than `f29af42`. The [separate repeat](../results/membership-retest.csv) ran 4,320 jobs across all six orders. The same Predis workload was still slower by 0.88%. Across all four repeated cases, median throughput changed by +0.19%, PHP CPU by −0.22% and Redis CPU by +0.19%. This provides little evidence of a consistent speedup or a persistent double-digit slowdown for large unmonitored jobs. The main table retains the original samples.

| 64 KiB mixed job | Main jobs/s change | Repeat jobs/s change | Repeat PHP CPU | Repeat Redis CPU |
| --- | ---: | ---: | ---: | ---: |
| PhpRedis, plain | −5.6% | +1.31% | −2.40% | −3.77% |
| PhpRedis, encrypted | −2.3% | +0.22% | +0.19% | +0.15% |
| Predis, plain | −10.3% | −0.88% | −0.32% | +0.24% |
| Predis, encrypted | +0.5% | +0.16% | −0.12% | +0.65% |

## How the tag limit affects costs

The [limit comparison](../results/tag-counts.csv) used encrypted 4 KiB jobs and unrelated monitored tags. These are medians across both clients relative to `f29af42`. At 256 watched tags the existing driver already sent a separate membership script. At 17 job tags the new check falls back to the existing lookup, with the cost of probing the set.

| Job tags | Watched | Pushes/s | Enqueue PHP CPU | Enqueue Redis CPU | Push bytes | Jobs/s | Total traffic |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1 | +19.37% | +0.40% | −36.79% | +1.68% | +1.45% | +0.50% |
| 16 | 1 | +30.98% | −9.45% | −40.18% | +10.29% | +6.75% | +3.03% |
| 17 | 1 | −0.99% | +0.72% | +1.03% | +1.11% | −1.09% | +0.33% |
| 1 | 256 | +24.82% | −3.75% | −40.02% | −3.23% | +3.70% | −0.99% |
| 16 | 256 | +30.35% | −6.18% | −42.44% | −2.55% | +10.95% | −0.82% |
| 17 | 256 | −0.09% | −0.72% | +1.30% | +0.97% | −0.45% | +0.31% |

## Cumulative results versus v0.3.0

These comparisons include earlier changes to the writer and worker. The tag check alone accounts for only part of the difference. Redis memory is per job, including Horizon.

| Main workloads | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Total traffic | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 44 | +42.96% | −18.05% | −37.49% | −4.00% | −57.71% | −27.91% | −22.15% |
| Previous 32 inputs | +41.54% | −17.80% | −36.74% | −3.11% | −51.57% | −28.03% | −22.15% |
| Active monitoring | +51.62% | −22.74% | −38.42% | −3.91% | −60.74% | −27.84% | −22.07% |
| Empty set, tagged jobs | +41.88% | −17.91% | −36.74% | −6.94% | −51.37% | −28.14% | −22.86% |
| No tags | +26.79% | −13.65% | −24.52% | −1.94% | −54.25% | −22.82% | −17.43% |
| Encrypted | +40.22% | −14.56% | −37.63% | −4.17% | −59.49% | −28.15% | −23.84% |
| Plain | +49.92% | −22.26% | −37.26% | −2.98% | −44.06% | −0.77% | ≈0% |

All 44 workloads beat v0.3.0 in jobs/s. Gains ranged from 22.94% to 66.58%. Including the dashboard read in elapsed time, throughput rose 39.95% at the median. Traffic fell 24.50% to 72.13%. Median traffic savings were 32.29 percentage points short of 90%. No workload met the 99.99% target across metrics.

## Compatibility checks

On PHP 8.5.13, Laravel 12.78 and 13.48 passed standalone checks on both clients. The [inline push tests](../tests/inline-push.php) cover changed monitoring sets, partial matches, duplicate and keyed labels, deferred events, redispatch, limits and fallbacks. [Permission tests](../tests/tag-permissions.php) revoke an active producer’s membership permission, check exactly one enqueue and one index write, and verify recovery after permissions return.

Additional checks covered concurrent delivery, stale reservations, missing decoders, JSON migration, memory pressure, receipt replay and a three-primary Redis Cluster. Mixed-version tests used compatible formats with v0.3.0 and packed IQ4 jobs with `f29af42`. The local PHP 8.4 binary could not start because `libnetsnmp.40.dylib` was missing. This run did not cover PHP 8.3, PHP 8.4, replica failover or a live deployment.

## Method and reproduction

The [main benchmark](../benchmarks/push-membership.py) ran 45,360 jobs in 756 batches of 60. Each build ran 44 workloads with PhpRedis and Predis, plain and encrypted commands, and 11 combinations of payload, delay and monitoring. The [tag limit test](../benchmarks/tag-counts.py) ran 6,480 more jobs in 108 batches. Every timed enqueue was warmed. We ran all six orders of the three builds for 256 B and 4 KiB in the main test, and three rotations for 64 KiB and the limit test.

The local macOS fixture used PHP 8.5.13, Redis 8.2.3, Horizon 5.52.0, Laravel 13.48, PhpRedis 6.3 and Predis 3.8.2. All builds used compact Horizon history, Zstd level 3, a 1,024-byte threshold and encrypted compression. Both newer builds used inline push, [IQ4](Metadata.md) and [encrypted packing](Encryption.md#pack-encrypted-commands). Keep those two writer changes disabled until all consumers support them. Inline metrics, lazy events and lazy dispatch were off.

Each batch checked the submitted tags, the per-tag index before drain, job content, delivery, attempts, metrics, completed history, monitored IDs and Redis command counts. Each workload contributes equally. We take medians within each workload and build, then the median percentage change across matched workloads. Small differences in local timings can be noise.

Jobs/s and CPU include enqueue and drain. Total traffic includes one dashboard read per job in pages of 25, 25 and 10. Heap is the larger incremental PHP peak from enqueue or drain. It excludes native allocations and process RSS. Redis key memory uses `MEMORY USAGE` while queued and after completion. Loopback protocol counters exclude transport headers, TLS and replication. These measurements cannot predict a cross-zone bill.

From the package root with Python 3.10+, rebuild the CSVs from the [main samples](../results/push-membership.jsonl), [limit samples](../results/tag-counts.jsonl) and [mixed repeat](../results/membership-retest.jsonl).

```bash
set -eu
work=$(mktemp -d)
for name in push-membership tag-counts membership-retest; do
    python3 "benchmarks/$name.py" "results/$name.jsonl" "$work/$name.csv"
    cmp "results/$name.csv" "$work/$name.csv"
done
```

For fresh measurements, use the matching Git checkout. Set `stock` to the absolute path of the [locked Horizon fixture](../TESTING.md#prepare-the-test-app). **Use a dedicated disposable loopback Redis server with no other clients.** These tests clear database 0 and the script cache on port 16386. Set `jobs_socket` to the private socket of that server.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 f29af42; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
for name in push-membership tag-counts membership-retest; do
    python3 "benchmarks/$name.py" "$work/$name.jsonl" "$work/$name.csv" \
        --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/f29af42" --run-id "$id"
done
```
