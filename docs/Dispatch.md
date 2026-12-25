# What changed after v0.3.0

This run used `f5ed756`. See the [newer comparison](Frames.md) for the IQ3-capable build.

For 43,200 jobs with compact Horizon history and no tags, **median throughput rose 22.1%**. The test used Zstd level 3 and unchanged Laravel jobs on both Redis clients. The following table gives equal weight to each of the 16 cases. Each comparison divides the candidate median by that case’s reference median, then takes the median change across cases.

| Metric | Change from v0.3.0 | Change from 5587050 |
| --- | ---: | ---: |
| Jobs/s | +22.1% | +0.9% |
| PHP CPU/job | −18.8% | −1.5% |
| Redis CPU/job | −15.4% | +0.3% |
| Combined CPU/job including reads | −15.4% | −0.7% |
| Peak PHP allocation | −19.0% | 0.0% |
| Protocol bytes/job including reads | −5.1% | ≈0.0% |

The previous build, `5587050`, already had [script caching, combined polling and staged Horizon payloads](Performance.md). Most of the improvement for immediate jobs was present in that build. The latest changes keep each job’s routing consistent, reuse the configuration repository within an event and reduce work for queue inspection, monitored tags and delayed jobs. Throughput rose in 10 of 16 immediate cases versus 5587050. It ranged from −8.0% to +6.9%. The 256-byte encrypted PhpRedis case was slowest relative to 5587050. Its combined CPU rose 9.0%. Use the raw ranges to judge whether a timing change will carry over to a particular host.

## Immediate jobs with no tags

Each cell shows the **candidate median and change from v0.3.0**. Throughput and CPU cover enqueue and worker drain. Traffic includes one full Horizon read per job. Peak PHP allocation is the larger incremental peak across enqueue and drain, measured per batch. The 64 KiB encrypted PhpRedis cases used up to 1.2% more Redis CPU even though combined CPU fell in every case. Redis server memory deltas, read costs and duration ranges are in the [PhpRedis CSV](../results/dispatch-phpredis.csv) and [Predis CSV](../results/dispatch-predis.csv). See the [key-level measurement](Performance.md#redis-memory-by-key) for the earlier identifier change. The latest code keeps the same stored format.

| Client | Field | Job | Jobs/s | PHP µs/job | Redis µs/job | Traffic B/job | Peak KiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | 256 B catalog | Plain | 2,684 (+31.4%) | 239 (-26.5%) | 135 (-18.6%) | 6,831 (-5.5%) | 32.8 (-1.2%) |
| PhpRedis | 256 B catalog | Encrypted | 2,204 (+17.2%) | 297 (-17.3%) | 159 (-8.4%) | 8,595 (-4.4%) | 34.4 (-1.1%) |
| PhpRedis | 4 KiB catalog | Plain | 2,157 (+28.7%) | 303 (-27.5%) | 147 (-20.6%) | 7,985 (-4.7%) | 56.4 (-10.3%) |
| PhpRedis | 4 KiB catalog | Encrypted | 1,592 (+10.2%) | 451 (-12.2%) | 179 (-1.0%) | 13,214 (-2.9%) | 65.3 (-22.1%) |
| PhpRedis | 64 KiB catalog | Plain | 1,243 (+32.8%) | 617 (-27.2%) | 189 (-15.3%) | 35,371 (-1.1%) | 304.4 (-19.7%) |
| PhpRedis | 64 KiB catalog | Encrypted | 465 (+16.5%) | 1,860 (-15.4%) | 294 (+1.2%) | 61,363 (-0.6%) | 501.3 (-31.5%) |
| PhpRedis | 64 KiB mixed | Plain | 803 (+33.2%) | 928 (-28.8%) | 318 (-10.6%) | 129,091 (-0.3%) | 302.7 (-18.4%) |
| PhpRedis | 64 KiB mixed | Encrypted | 327 (+11.4%) | 2,529 (-12.0%) | 533 (+0.7%) | 227,777 (-0.2%) | 501.3 (-33.7%) |
| Predis | 256 B catalog | Plain | 2,345 (+18.6%) | 286 (-15.8%) | 142 (-15.7%) | 6,831 (-55.4%) | 33.6 (-2.3%) |
| Predis | 256 B catalog | Encrypted | 2,179 (+18.6%) | 312 (-15.8%) | 149 (-15.4%) | 8,595 (-49.7%) | 35.7 (-2.8%) |
| Predis | 4 KiB catalog | Plain | 2,091 (+20.0%) | 333 (-16.3%) | 146 (-17.3%) | 7,986 (-51.5%) | 57.5 (-8.5%) |
| Predis | 4 KiB catalog | Encrypted | 1,575 (+29.1%) | 470 (-21.7%) | 169 (-23.6%) | 13,215 (-39.1%) | 65.3 (-22.1%) |
| Predis | 64 KiB catalog | Plain | 1,231 (+35.2%) | 626 (-26.9%) | 187 (-22.1%) | 35,372 (-19.4%) | 304.4 (-19.7%) |
| Predis | 64 KiB catalog | Encrypted | 506 (+24.2%) | 1,724 (-20.3%) | 245 (-15.8%) | 61,363 (-12.2%) | 501.3 (-31.5%) |
| Predis | 64 KiB mixed | Plain | 789 (+24.4%) | 952 (-22.7%) | 314 (-9.2%) | 129,091 (-6.2%) | 336.8 (-9.2%) |
| Predis | 64 KiB mixed | Encrypted | 371 (+17.5%) | 2,247 (-15.9%) | 452 (-9.1%) | 227,777 (-3.6%) | 544.8 (-28.0%) |

## Tagged jobs with zero matches

Many jobs carry tags even when the monitoring set is empty. We ran 6,400 more jobs with three tags each and a 4 KiB catalog field. The monitoring set was empty or contained 4,096 unrelated tags, so none of the jobs matched. Each row gives the **v0.3.0 → candidate** medians for four alternating pairs of 100 jobs. The [CSV](../results/monitoring.csv) and [raw measurements](../results/monitoring.jsonl) include CPU and traffic with dashboard reads.

| Client | Monitored tags | Job | Jobs/s | PHP µs/job | Redis µs/job | Traffic B/job | Peak KiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | 0 | Plain | 1,784 → 1,979 | 386 → 336 | 177 → 174 | 8,620 → 8,224 | 54.4 → 47.2 |
| PhpRedis | 0 | Encrypted | 1,407 → 1,656 | 521 → 430 | 191 → 176 | 13,990 → 13,594 | 79.4 → 62.2 |
| PhpRedis | 4,096 | Plain | 429 → 2,176 | 1,765 → 298 | 570 → 164 | 180,659 → 8,450 | 433.9 → 47.2 |
| PhpRedis | 4,096 | Encrypted | 389 → 1,637 | 1,975 → 432 | 595 → 182 | 186,028 → 13,820 | 439.4 → 62.2 |
| Predis | 0 | Plain | 1,634 → 1,924 | 427 → 362 | 187 → 161 | 16,712 → 8,224 | 54.4 → 48.3 |
| Predis | 0 | Encrypted | 1,225 → 1,501 | 600 → 487 | 218 → 181 | 22,082 → 13,594 | 79.4 → 62.2 |
| Predis | 4,096 | Plain | 155 → 1,926 | 5,879 → 354 | 565 → 167 | 188,750 → 8,451 | 433.9 → 48.3 |
| Predis | 4,096 | Encrypted | 142 → 1,445 | 6,398 → 499 | 632 → 196 | 194,120 → 13,820 | 439.4 → 62.2 |

With an empty set, throughput improved 10.9–22.5% and total traffic fell 2.8–50.8%. A warm check against an empty set uses the same command as before. A new repository incurs [extra first-call traffic](Tags.md#startup-cost) for tagged jobs. Jobs with no tags perform no lookup.

With 4,096 unrelated tags, checking membership inside Redis cut total traffic **92.6–95.5%**. Those gains require enough monitored tags for transferring the list to dominate the cost. A separate [single-lookup test](Tags.md) cut traffic 99.9931% at 131,072 monitored tags. That percentage covers the lookup alone. A uniform 99.99% reduction would leave less than one byte for a typical 256-byte job. [Incompressible data](Coverage.md) also limits the possible savings.

## Delays, inspection and delivery

- [Delayed and retried jobs](Due.md) covered 32,400 jobs and 39,600 attempts. Plain queues can migrate and reserve in one call. Horizon still publishes the migration event first. For an empty ready list, a worker can retain the first migrated frame of 256 bytes through 1 MiB until reservation. Redis compares the length and SHA-1 fingerprint before omitting a duplicate transfer. Redis chooses the current member and attempt number. Another worker can reserve first, and a different body comes back in full. This check assumes trusted Redis data. It has no authentication role.
- [Queue inspection](Inspection.md) covered 7,200 jobs. Constructing inspection records from decoded arrays and discarding consumed replies reduced peak allocations by 31–32% on 100-job queues of 64 KiB mixed data. The API still loads the entire queue.
- [Delivery and recovery](Validation.md) covered worker exits, pressure, Redis Cluster failover and changing queue routes. Handlers still need to tolerate redelivery.

## Reproduce

The source fingerprint of the candidate is `c66be930b2f9c82e4b2cef6964d6f69c606ed52f6a37bf9516c396959d0a990b`. The [PhpRedis](../results/dispatch-phpredis.jsonl) and [Predis](../results/dispatch-predis.jsonl) raw samples include all three versions. Each client ran six groups of 150 jobs per version and case, covering all six possible version orders. The other inputs follow the [earlier test setup](Performance.md#what-the-measurements-cover). Pending payload reuse was off. The harness verifies the body and Horizon copies, delivery order, content, attempts where applicable, queue cleanup and worker timers. Production latency, traffic mix, native memory and network overhead can differ. Server-wide Redis memory includes allocator and client buffer changes. The data excludes TLS, TCP and replication. Use provider counters to estimate cross-zone costs.

Use Linux, Python 3.10+, Git, Docker, taskset, GNU patch and the [locked Horizon checkout](../TESTING.md#prepare-the-test-app). From this branch, set `stock` to that checkout’s absolute path. The tests use disposable Redis instances on loopback ports 16385 and 16421. Substitute available CPU numbers if needed. Without the intermediate commit, omit the second archive command and the `--previous` option for a two-version run.

```sh
set -eu
work=$(mktemp -d)
mkdir "$work/base" "$work/previous"
git archive v0.3.0 src config VERSION | tar -x -C "$work/base"
git archive 5587050 src config | tar -x -C "$work/previous"
for client in phpredis predis; do
    out="$work/dispatch-$client"
    python3 benchmarks/performance.py run "$stock" "$work/base" "$out.jsonl" \
        --cpu 2 --client "$client" --previous "$work/previous" --reps 6
    python3 benchmarks/performance.py summarize "$out.jsonl" "$out.csv"
done
python3 benchmarks/monitoring.py "$work/monitoring.jsonl" "$work/monitoring.csv" \
    --cpu 1 --horizon "$stock" --baseline "$work/base"
```

To verify the supplied measurements offline, use a fresh output directory.

```sh
work=$(mktemp -d)
for client in phpredis predis; do
    python3 benchmarks/performance.py summarize "results/dispatch-$client.jsonl" "$work/$client.csv"
    cmp "results/dispatch-$client.csv" "$work/$client.csv"
done
python3 benchmarks/monitoring.py results/monitoring.jsonl "$work/monitoring.csv"
cmp results/monitoring.csv "$work/monitoring.csv"
```
