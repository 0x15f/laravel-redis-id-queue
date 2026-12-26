# Horizon tag lookups during enqueue

This report describes `f29af42`. See [populated monitoring sets](PushMembership.md) for the current behavior, limits and measurements.

If jobs carry tags and Horizon monitors none of them because the monitoring set is empty, the producer can save one round trip per push. Across 16 such workloads, median enqueue throughput rose **35.11%** over `fca09af` and Redis CPU during enqueue fell **41.09%**. Dispatch and drain together ran **10.34%** faster. Redis transferred about **21 fewer bytes per job**. Most of the benefit came from avoiding a request.

This is part of [inline push](InlinePush.md), off by default. It requires compact Horizon history and a stable, shared standalone Redis database. Enable `ID_QUEUE_INLINE_PUSH=true` at application boot, refresh cached configuration and restart producers. Existing inline push users get this change on upgrade. No job edits, new keys, payload changes or reader upgrades are required for the tag check. Redis Cluster continues to publish with separate writes.

## When the result applies

- **Untagged jobs** already skip tag lookups. They send no new Redis key or command.
- **Tagged jobs** can add the prefixed `monitoring` key to the [enqueue script](../src/InlinePush.php). Only after the queue insertion succeeds does the script use `SCARD` to count monitored tags. An explicit zero lets the [first synchronous listener](../src/InlinePushTags.php) skip fetching the set. The check covers at most 32 tags of up to 256 bytes each.
- **A populated set** keeps the ordinary lookup, even when the particular job has no matching tags. To avoid paying for two reads each time, the producer leaves the extra key out of its next 16 eligible pushes on that Horizon client. Each still checks monitoring normally. A denied check also backs off. The producer never uses a previous zero to skip a future lookup.

For eligible jobs the producer observes an empty monitoring set at insertion time. Monitoring enabled by another process **after insertion** may miss the per-tag index for that push. The older listener read slightly later. [Completion](Completion.md) independently checks Redis again, so monitoring enabled during execution can still affect completed history. Disable inline push and restart producers if you need the original observation time.

The optimization checks Horizon 5.52.0’s `StoreMonitoredTags` implementation and the dispatcher’s first listener. Later observers still receive `JobPushed`. Event deferral, repeated dispatch, an earlier observer, a wrapped listener and a different repository or Redis connection use the normal lookup. The temporary result belongs to one event and expires when synchronous dispatch returns. The queue keeps the [usual restrictions](InlinePush.md#when-to-enable-it) on client routing, credentials, marker lifetime and permissions.

A denied `SCARD` inside Lua leaves the job published. The listener performs its ordinary read. If a Redis ACL selector rejects the extended key list before Lua starts, the existing fallback writes history and the queue separately. This can cost an extra transfer of the job body. The driver never retries an ambiguous publication. Check tag counts, pending history, CPU and worker latency before rolling out.

## Compared with fca09af

Both builds used inline push, encrypted packing, compact metadata and eager events. The table separates producer CPU and network use from whole-job throughput. Positive percentages mean the measurement increased. Each workload has equal weight.

| Input | Cases | Pushes/s | Producer PHP CPU | Enqueue Redis CPU | Push bytes | Jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty set, tagged jobs | 16 | +35.11% | −7.10% | −41.09% | −1.00% | +10.34% |
| 256 B | 4 | +44.29% | −10.06% | −41.42% | −1.37% | +11.39% |
| 4 KiB, immediate | 4 | +32.77% | −6.72% | −41.73% | −1.02% | +10.62% |
| 4 KiB, delayed | 4 | +35.45% | −7.42% | −41.70% | −1.00% | +10.34% |
| 64 KiB, mixed | 4 | +13.40% | −3.52% | −35.79% | −0.07% | +4.68% |
| Encrypted, empty set and tagged | 8 | +27.14% | −5.66% | −41.28% | −0.92% | +10.89% |
| No tags | 8 | −0.22% | +1.68% | +0.22% | ≈0% | +0.26% |
| Monitored tag | 8 | −1.39% | +2.81% | +1.07% | +0.12% | −0.13% |
| All inputs | 32 | +5.51% | −2.27% | −17.37% | −0.04% | +2.59% |

Every tagged workload with an empty set completed faster. Gains in jobs/s ranged from 2.35% to 18.81%. For that group, PHP and Redis CPU for enqueue plus drain fell 3.55% and 12.58%. Total traffic including dashboard reads fell 0.26%. Producer peak PHP heap rose 0.13%. The median of the larger of the enqueue and drain peaks was unchanged.

The [raw results](../results/push-tags.jsonl) count tag reads separately from other Redis operations. Across 5,040 eligible pushes, separate `SMEMBERS` calls fell from 5,040 to zero, with 5,040 in-script `SCARD` calls. The 2,880 monitored pushes still made 2,880 separate reads, plus 192 in-script probes. The 2,880 tagless pushes used neither command. The worst whole-job change was −4.17% for a monitored 4 KiB encrypted workload on PhpRedis.

## Cumulative results versus v0.3.0

The baseline used compact Horizon history, Zstd level 3 and encrypted compression, as did both newer builds. The newer builds also enable [IQ4](Metadata.md), [packing](Encryption.md#pack-encrypted-commands) and [inline push](InlinePush.md). These older optimizations account for most of the bandwidth reduction. Keep IQ4 and packing disabled until all readers support them.

| Input | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Traffic | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 32 | +39.08% | −17.19% | −33.20% | −3.11% | −51.50% | −28.02% | −22.19% |
| Empty set, tagged jobs | +45.53% | −19.83% | −37.15% | −6.95% | −51.37% | −28.14% | −22.85% |
| No tags | +26.05% | −13.09% | −23.98% | −1.94% | −54.25% | −22.84% | −17.44% |
| Monitored tag | +40.58% | −20.80% | −32.24% | −1.72% | −55.38% | −27.85% | −22.20% |
| Encrypted | +34.90% | −14.60% | −34.22% | −4.17% | −57.81% | −28.15% | −23.64% |
| Plain | +44.85% | −21.33% | −33.13% | −2.89% | −32.72% | −0.78% | −0.04% |

All 32 cases were faster than v0.3.0. Whole-job throughput gains ranged from 24.39% to 62.26%. The median gain including one dashboard read per job was 36.69%. Traffic fell 24.50% to 69.64%, short of the 90% bandwidth goal. The 99.99% targets remain unmet.


## Fresh Horizon connections

The [connection test](../benchmarks/push-start.php) timed 7,008 pushes, split evenly between [fca09af](../results/push-tags-start-previous.csv) and [this build](../results/push-tags-start-current.csv). Each trial started with a fresh, already connected Horizon client. The queue connection and scripts were warm. Timings include the first marker write required by inline push and exclude connection setup. The test used an encrypted job with one tag, a repetitive 4 KiB field and an empty monitoring set. Inline metrics, IQ4 and packing were enabled.

Each batch size ran 12 times per client and build, alternating inline push on and off. The table compares medians with inline push **on** for both builds. The test checked job execution and Horizon metrics after timing each batch. The single-push figures are particularly sensitive to scheduling.

| Client | Batch | Previous µs/push | Current µs/push | Time | PHP CPU | Redis CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | 1 | 922.9 | 509.0 | −44.85% | −13.19% | −29.97% |
| PhpRedis | 8 | 438.9 | 334.9 | −23.70% | −4.98% | −38.86% |
| PhpRedis | 64 | 418.6 | 320.4 | −23.45% | −5.77% | −42.38% |
| Predis | 1 | 550.9 | 450.2 | −18.28% | −4.67% | −22.73% |
| Predis | 8 | 464.8 | 369.0 | −20.61% | +0.08% | −38.40% |
| Predis | 64 | 437.7 | 332.0 | −24.16% | −8.83% | −42.65% |

## Method

The [main benchmark](../benchmarks/push-tags.py) ran on macOS over loopback with PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. It crossed eight inputs with both clients and plain or encrypted jobs. Each of the 540 samples handled 60 jobs, for 32,400 jobs across three builds. The test rotated the builds through all six orders for the smaller inputs and three orders for 64 KiB. Delayed jobs were immediately due. The compression threshold was 1,024 bytes. Inline metrics were disabled. Laravel and Horizon events were eager.

Each sample checked delivery, attempts, content hashes, tags, metrics, dashboard history, storage formats and Redis command counts. The [CSV](../results/push-tags.csv) records per-workload measurements. The summary takes the median per workload and build, computes paired percentage changes and then takes their median. Small timing changes may reflect local variation.

Jobs/s and CPU cover enqueue and drain. Traffic includes one dashboard read per job, in pages of 25, 25 and 10. It excludes replication, TLS and transport overhead. Peak PHP heap uses the larger incremental peak from enqueue and drain. It excludes native allocations and does not measure process RSS. Redis memory covers keys while queued and after completion. Measure your own payload mix and network latency before projecting cross-zone savings.

Standalone checks passed on Laravel 12.78 and 13.48 with both clients. Separate checks covered Redis permissions, memory pressure, stale leases, missing decoders, legacy JSON and mixed workers on compatible formats. A three-primary Cluster passed queue, migration and dashboard checks on Laravel 13.48. These local runs used PHP 8.5 only.

## Reproduce

From the package root, replay recorded runs with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/push-tags.py results/push-tags.jsonl "$work/push-tags.csv"
cmp results/push-tags.csv "$work/push-tags.csv"
for version in previous current; do
    python3 benchmarks/push-start.py "results/push-tags-start-$version.jsonl" "$work/start-$version.csv" --tagged "$version"
    cmp "results/push-tags-start-$version.csv" "$work/start-$version.csv"
done
```

For fresh measurements run from a checkout at `f29af42` and set `stock` to the [locked Testbench checkout](../TESTING.md#prepare-the-test-app). **Use dedicated disposable loopback Redis servers only.** The main benchmark clears database 0 and the script cache on port 16386. Point `jobs_socket` at that server’s private Unix socket. The connection test writes to port 16382. Keep other clients off both instances.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 fca09af; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/push-tags.py "$work/live.jsonl" "$work/live.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/fca09af" --run-id "$id"

export REDIS_HOST=127.0.0.1 REDIS_PORT=16382 CACHE_STORE=array QUEUE_CONNECTION=redis
mkdir -p "$work/fca09af/benchmarks"
cp benchmarks/{push-start,RedisMeter}.php "$work/fca09af/benchmarks/"
for client in phpredis predis; do
    versions=(previous current)
    if [ "$client" = predis ]; then versions=(current previous); fi
    for version in "${versions[@]}"; do
        src=.
        flags=(--tagged)
        if [ "$version" = previous ]; then
            src="$work/fca09af"
            flags+=(--previous)
        fi
        REDIS_CLIENT="$client" php -d opcache.enable_cli=0 \
            "$src/benchmarks/push-start.php" "$stock" "${flags[@]}" > "$work/$version-$client.jsonl"
    done
done
for version in previous current; do
    cat "$work/$version-phpredis.jsonl" "$work/$version-predis.jsonl" > "$work/start-$version.jsonl"
    python3 benchmarks/push-start.py "$work/start-$version.jsonl" "$work/start-$version.csv" --tagged "$version"
done
```
