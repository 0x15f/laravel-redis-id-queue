# Horizon history without duplicate timestamps

Horizon 5.52 reads `reserved_at`, `completed_at` and `failed_at` from Redis. It gets the dispatch time from the payload. Its normal job pages and failed-job lookup never request the hash fields `created_at` and `updated_at`. You can omit those two fields on compact ID records to reduce Redis memory and write traffic to replicas.

**Keep the default if you export either field directly from Redis.** Check custom dashboards, observability tools and maintenance scripts first. This option affects every connection using compact Horizon storage. It does not change the job envelope or delete the queue payload.

```dotenv
ID_QUEUE_DASHBOARD_TIMESTAMPS=false
```

If you already published the package config, add `'dashboard_timestamps' => env('ID_QUEUE_DASHBOARD_TIMESTAMPS', true)` to `config/id-queue.php`. Refresh cached configuration and restart producers and workers. No changes to job classes are needed.

Existing records keep their original layout. New workers keep updating a timestamp if either field exists, including when an older worker added only `updated_at`. Mixed versions can therefore save less during rollout. A missing record rebuilt after expiration uses the recovering worker's settings. A new dispatch of the same UUID clears stale timestamps when omission is enabled. Legacy JSON writes keep their timestamps. If Horizon adds either field to its requested keys, this driver keeps both for new records.

To roll back, return the setting to `true` and restart. It cannot reconstruct previously omitted timestamps. Wait for records written with timestamps off to expire before relying on those fields in a raw Redis consumer.

## What changed per job

Omitting the fields saved **139–142 bytes per completed Horizon hash** in the matched comparison. For a million retained jobs that works out to about 134 MiB on this Redis build. The difference in throughput was small and inconsistent. Choose this setting for memory or replica traffic.

| Timestamps off compared with | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Client bytes | Queued key memory | Retained key memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| v0.3.0, all 16 cases | +15.90% | −16.02% | −11.54% | −12.18% | −5.44% | −5.45% | −4.15% |
| v0.3.0, 12 without monitored tags | +16.94% | −16.94% | −12.53% | −11.99% | −5.44% | −5.45% | −4.15% |
| v0.3.0, 4 with monitored tags | +11.68% | −16.02% | −9.18% | −17.88% | −23.23% | −5.55% | −4.12% |
| v0.3.0, 8 encrypted | +12.82% | −11.61% | −10.88% | −23.68% | −4.15% | −4.15% | −3.30% |
| Previous build `9d94d09`, all cases | −0.21% | −0.35% | +0.08% | 0.00% | ≈0% | −4.87% | −4.15% |
| Same build with timestamps on, all cases | +0.40% | −0.55% | −0.55% | 0.00% | ≈0% | −4.87% | −4.13% |

All 16 cases beat v0.3.0 on throughput. The smallest gain was 8.86% for encrypted 64 KiB mixed data on Predis. Including a dashboard read, combined PHP and Redis CPU fell 12.79% at the median. Against `9d94d09`, seven cases were faster and the worst slowdown was 4.15% on monitored 4 KiB encrypted jobs with PhpRedis. Against this build with timestamps on, nine were faster and the largest slowdown was 6.88% on unmonitored 4 KiB encrypted jobs with Predis.

With the default unchanged, throughput against `9d94d09` rose 0.30% at the median and fell 7.92% in the worst case, unmonitored 4 KiB plain jobs on Predis.

An earlier pilot showed an 18.8% slowdown for monitored encrypted Predis jobs with timestamps on. It did not recur in the final larger retest, where that case gained 0.48% against `9d94d09`. With timestamps off, the four retested cases gained 12.21% at the median against v0.3.0 and lost 1.09% against `9d94d09`. Switching the option off reduced retained memory by 3.82% against the same build with timestamps on. All four cases were slower in that comparison, by 0.76% at the median and 2.45% at worst.

The [main comparison](../results/history.csv) includes 27,840 successful jobs. Each case ran four times per build in balanced order. The table reports the median across cases of each change in the per-case median. All cases use Horizon. Four include a monitored tag. Eight use Laravel encrypted commands. The [monitored retest](../results/history-tagged.csv) adds 24,000 jobs with 375 per batch instead of 125. The main run used synthetic catalog fields of 256 B and 4 KiB and a 64 KiB mixed field. The retest used the 4 KiB catalog field.

Redis key memory comes from `MEMORY USAGE ... SAMPLES 0` on the isolated database. Queued memory includes the backlog and Horizon's pending records. Retained memory includes the history and indexes after completion. Neither measures server RSS. Jobs/s and CPU cover enqueue and processing. PHP heap is the larger incremental peak of those phases. Client bytes include one full dashboard read per job. The matched comparison with the new default isolates the option. Comparisons with v0.3.0 include earlier driver improvements.

## Delayed jobs with a replica

The [replication comparison](../results/history-replica.csv) ran 7,500 delayed jobs on PhpRedis. It measured application traffic and the replication stream separately. The new code with timestamps off sent **181–182 fewer bytes per job to the replica** than `9d94d09` across six matched cases. This includes the change to skip rewriting an unchanged pending status during migration. Application traffic changed by less than 2 bytes per job in either direction. At a million jobs, that saves about 181 MB per replica. Only traffic that crosses an availability zone affects the cross-zone total.

Against v0.3.0, replica traffic fell 11.35% for small plain jobs and 0.53% for mixed 64 KiB encrypted jobs. The two timestamps cost roughly the same number of bytes at either size.

For encrypted jobs, [IQ3 packing](Encryption.md#pack-encrypted-commands) saved a further 13.95–42.66% of application bytes and 10.02–42.06% of replica bytes compared with the same trimmed records using IQ2. That is a separate option. Upgrade every reader before enabling it.

## Limits and validation

The 99.99% target remains unmet. A 99.99% throughput increase would nearly double jobs/s. The observed median increase was 84.09 percentage points short. A 99.99% reduction from 7,227 client bytes per small plain PhpRedis job would allow less than one byte per job, even including dispatch, reservation, acknowledgement and the Horizon read. The current per-job Redis protocol cannot achieve that. Use a production traffic mix to estimate savings. The measured percentages are unweighted across cases.

All runs used native macOS, Redis 8.2.3 with the libc allocator, PHP 8.5.13, Laravel 13.48, Horizon 5.52, PhpRedis 6.3.0 or Predis 3.8.2, and Zstd level 3. Compression was enabled for encrypted commands with a 1 KiB threshold. [Sparse attempts](Counters.md), deferred events and pending frame reuse were off. Short timings on shared hardware can vary. The measurements exclude business logic, TLS and cross-zone latency.

The final build passed 130 history checks per client on both standalone Redis and a three-primary Cluster. Coverage includes mixed producers, incomplete hashes, re-dispatch, legacy JSON, retries and expired records. The broader suites covered migrations, missing codecs, stale leases, memory pressure and receipt recovery. The concurrency test recorded 400 unique completions and 100 releases across four consumers. Both clients also passed cross-version checks with v0.3.0 in both directions. These checks do not establish exactly-once execution or validate a production failover.

## Reproduce

Rebuild the CSVs and print the aggregate changes from the package root using Python 3.10 or newer.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/history.jsonl "$work/history.csv" --history
cmp results/history.csv "$work/history.csv"
python3 benchmarks/replication.py results/history-replica.jsonl "$work/replica.csv" --history
cmp results/history-replica.csv "$work/replica.csv"
python3 benchmarks/counters.py results/history-tagged.jsonl "$work/tagged.csv" --tag-retest
cmp results/history-tagged.csv "$work/tagged.csv"
```

For fresh runs, prepare the [locked Horizon app](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use the measured source tree with fingerprint `8a92723136053396379a6bd170399fc7e3d66e15a02194341c5bbe2095c4f47f`. The immediate benchmark **flushes the database and script cache** on a dedicated Redis instance on loopback port 16386. Set `socket` to that instance's private Unix socket.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 9d94d09
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
test -n "$id"
for test in history tag-retest
do
    python3 benchmarks/counters.py "$work/$test.jsonl" "$work/$test.csv" "--$test" \
        --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/9d94d09" --run-id "$id"
done
```

For replication, use the [disposable pair setup](Replication.md#reproduce) with `v0.3.0` and `9d94d09` as the archived revisions. In its final command substitute `--prior "$work/9d94d09" --current . --history --unpinned` for the older sources and CPU argument.
