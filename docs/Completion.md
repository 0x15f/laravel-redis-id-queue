# Horizon completion and monitored tags

The measurements below use separate queue acknowledgements. For eligible workers on shared standalone Redis, [inline acknowledgement](InlineAck.md) can combine the lease removal with this completion step.

Compared with `c7cb000`, median end-to-end throughput increased 9.52% with the default writer and 7.00% with IQ4 and encrypted packing. All 16 workloads with tags finished faster with each writer. The biggest improvement was on monitored jobs. With no job tags, throughput changed by +1.49% at default settings and −0.73% with IQ4. Three of four tagless IQ4 cases slowed down, at worst by 1.57%.

This change targets CPU and worker round trips. Incremental PHP peak memory was unchanged at the median and median client traffic fell by only 0.21% at default settings. For larger bandwidth savings see the [IQ4 results](#cumulative-results-since-v030) below.

## What the worker does

Horizon indexes a job under each monitored tag when it enters the queue. At completion it checks the current selection again. If an operator starts or stops monitoring a tag while the job runs, the two decisions can differ. The driver preserves both decisions.

With compact history enabled on the tested Horizon 5.52.0 listener, ordinary successful ID jobs use the following paths.

| Job | Completion work |
| --- | --- |
| No tags | Write the normal completion record. Skip monitoring. |
| Tags, empty monitoring set | Check `SCARD` inside the existing completion script. A worker that previously saw monitored tags may test membership directly instead. |
| Tags, nonempty monitoring set | Check `SISMEMBER` for each tag until a match. A match adds the job to `monitored_jobs` and applies the monitored retention period, even if shorter. |

A worker's initial guess is an empty set. The guess chooses a query. Redis checks the live set before writing. If the empty-set check finds members, the driver returns to Horizon's usual listener. The check and completion share one round trip in the steady state. For a matching job this also avoids the separate `remember` call that used to read and update the same record again. Both indexes receive the same completion time.

No queue format, configuration or job changes are required. The service provider leaves an existing application binding alone. It only installs this optimization when the installed `MarkJobAsComplete` source matches the tested listener. Different source files, including different line endings, keep Horizon's normal listener. Legacy jobs, custom repositories, failures and Horizon retry children use the normal path. So do non-string tags, more than 32 tags, tags longer than 256 bytes and tagged jobs with zero retention.

If a tagged record needs restoring or the membership read is unavailable, the script returns before writing and the regular listener handles the job. Redis ACLs that reject the extra script keys can also fall back. A failed write to `monitored_jobs` preserves ordinary completion and its TTL and reports the error. Redis scripts do not roll back earlier writes. Queue acknowledgement and dashboard completion remain separate operations. See [operations and recovery](../OPERATIONS.md) for the delivery guarantees.

## Cost of this change

The [main comparison](../results/completion.csv) uses `c7cb000` as the previous build. Each row compares matching settings. Default disables compact metadata and encrypted command packing. IQ4 enables both. All runs use Zstd level 3 with a 1 KiB threshold, encrypted compression and compact dashboard storage. [Upgrade every reader](Metadata.md#rollout) before enabling IQ4 or packing.

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | Worker jobs/s | Worker PHP CPU | Worker Redis CPU | Worker traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +9.52% | −4.26% | −10.35% | +16.56% | −8.45% | −15.03% | −0.61% |
| Default, tagged, none monitored | +9.52% | −3.32% | −10.35% | +16.56% | −7.79% | −15.03% | −0.61% |
| Default, tagless | +1.49% | −2.33% | −2.14% | +1.32% | −1.47% | −1.33% | ≈0% |
| Default, monitored | +17.26% | −8.54% | −17.35% | +29.65% | −13.13% | −27.28% | −6.64% |
| Default, encrypted | +5.93% | −2.20% | −7.29% | +10.49% | −3.57% | −13.16% | −0.51% |
| IQ4, all | +7.00% | −2.68% | −9.76% | +13.02% | −4.54% | −14.82% | −0.72% |
| IQ4, tagged, none monitored | +7.00% | −2.68% | −9.76% | +13.02% | −4.54% | −14.82% | −0.72% |
| IQ4, tagless | −0.73% | +0.65% | +0.35% | +0.11% | −0.45% | −0.24% | ≈0% |
| IQ4, monitored | +14.62% | −5.92% | −16.65% | +29.25% | −11.99% | −27.90% | −7.63% |
| IQ4, encrypted | +6.78% | −1.99% | −10.04% | +11.16% | −2.68% | −13.38% | −0.67% |

Worker measurements cover reservation, the synthetic handler, acknowledgement and Horizon updates. The first three columns cover dispatch plus worker time. A Redis command counted inside a Lua script does not require another network round trip.

At default settings, monitored jobs used 40 Redis commands per job during drain, down from 45. With tags and an empty monitoring set, the count held at 39. A separate lookup became a call inside the completion script. Jobs with no tags stayed at 38. The tagless path already skipped the Redis lookup, so small differences there should be treated cautiously.

## Encrypted Predis repeat

The [previous run](Attributes.md) saw a slowdown on encrypted 4 KiB Predis jobs without tags. These [tagless](../results/completion-tagless-retest.csv) and [tagged](../results/completion-retest.csv) repeats each use 10,000 jobs across five configurations. The monitoring set stays empty. The main matrix uses batches of 85 and 100, respectively. Both repeats use batches of 400.

| Writer and tags | Batch | Previous jobs/s | Current jobs/s | Jobs/s | Worker PHP CPU | Worker Redis CPU | Jobs/s vs v0.3.0 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, one tag | 100 | 654.7 | 732.2 | +11.84% | −15.14% | −17.34% | +21.52% |
| Default, one tag | 400 | 703.1 | 754.9 | +7.37% | −3.40% | −14.34% | +24.59% |
| Default, no tags | 85 | 790.2 | 794.4 | +0.53% | −1.50% | −0.40% | +12.19% |
| Default, no tags | 400 | 803.3 | 805.8 | +0.32% | +0.06% | −0.46% | +11.64% |
| IQ4, one tag | 100 | 656.4 | 703.6 | +7.18% | −3.64% | −14.55% | +16.77% |
| IQ4, one tag | 400 | 688.8 | 744.2 | +8.05% | −5.45% | −14.89% | +22.83% |
| IQ4, no tags | 85 | 809.7 | 804.4 | −0.65% | +1.37% | −0.33% | +13.60% |
| IQ4, no tags | 400 | 811.0 | 783.1 | −3.44% | +3.85% | +3.15% | +8.49% |

The larger repeats confirmed a gain for tagged jobs at both settings. With no tags, default throughput was nearly flat and IQ4 throughput fell 3.44% versus `c7cb000`. In that case worker PHP CPU rose 3.85% and Redis CPU rose 3.15%. The completion change does not remove a Redis request from a job without tags. The tagless IQ4 regression remains unresolved. IQ4 still transferred 58.69% fewer bytes and completed 8.49% more jobs per second than v0.3.0 on this repeat.

## Cumulative results since v0.3.0

These comparisons include all changes since v0.3.0. That release already compressed the job and its Horizon record. For the original comparison against stock Laravel, see [Horizon bandwidth and performance](../BENCHMARK.md).

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | PHP peak | Client traffic | Queued memory | Retained memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +22.10% | −16.74% | −18.13% | −13.04% | −6.56% | −0.61% | ≈0% |
| Default, tagged, none monitored | +22.10% | −15.90% | −18.13% | −11.99% | −6.12% | −0.61% | ≈0% |
| Default, tagless | +13.70% | −14.95% | −12.40% | −17.82% | −22.66% | −0.61% | +0.01% |
| Default, monitored | +28.52% | −19.58% | −23.71% | −17.88% | −25.94% | −0.66% | ≈0% |
| Default, encrypted | +18.47% | −12.63% | −17.31% | −22.70% | −5.60% | −0.48% | ≈0% |
| Default, PhpRedis | +20.86% | −17.80% | −17.31% | −16.39% | −5.60% | −0.61% | ≈0% |
| Default, Predis | +22.24% | −15.54% | −19.23% | −11.58% | −46.34% | −0.61% | ≈0% |
| IQ4, all | +19.40% | −16.01% | −19.47% | −13.34% | −38.93% | −27.57% | −22.15% |
| IQ4, tagged, none monitored | +19.40% | −16.25% | −19.47% | −12.68% | −38.51% | −27.67% | −22.47% |
| IQ4, tagless | +14.98% | −13.08% | −13.10% | −17.82% | −44.86% | −14.45% | −12.12% |
| IQ4, monitored | +26.75% | −16.87% | −24.11% | −17.88% | −46.55% | −14.40% | −11.78% |
| IQ4, encrypted | +17.84% | −10.49% | −21.03% | −22.70% | −44.12% | −28.13% | −24.13% |
| IQ4, PhpRedis | +23.31% | −18.94% | −19.35% | −16.39% | −25.02% | −27.56% | −22.11% |
| IQ4, Predis | +18.04% | −12.02% | −19.47% | −12.98% | −58.32% | −27.57% | −22.15% |

Peak PHP is the larger incremental heap peak during dispatch or drain per batch. Redis key sizes include the queue and Horizon before execution and the retained history after completion. Traffic includes a full dashboard read for every job. The percentages above are medians across cases. For capacity planning the next table divides **total bytes by total jobs** for each payload group. Large jobs have more influence on overall traffic.

| Input field | v0.3.0 B/job | Default B/job | IQ4 B/job | IQ4 vs v0.3.0 |
| --- | ---: | ---: | ---: | ---: |
| 256 B | 12,390 | 7,830 | 6,222 | −49.78% |
| 4 KiB | 15,675 | 10,739 | 8,361 | −46.66% |
| 64 KiB | 183,131 | 178,571 | 129,189 | −29.46% |
| All jobs | 34,049 | 29,265 | 21,686 | −36.31% |

The 99.99% improvement target remains open. Across the 20 workloads, default throughput gains over v0.3.0 ranged from 8.72% to 31.68%. The biggest absolute traffic savings came from 64 KiB jobs. Estimates for cross-zone charges need the actual size distribution, monitoring mix, client and dashboard usage.

## Method and compatibility

The [52,000-job matrix](../results/completion.jsonl) tests PhpRedis and Predis, each with plain and encrypted jobs. Tagged jobs with no monitored tags use 256 B and 4 KiB catalog fields and a 64 KiB mixed field. The 4 KiB catalog case also runs without any job tags and with a monitored tag. Every job declares tries and timeout through PHP attributes and gets its exception limit from a magic getter. The untimed checks validate settings, job tags, dashboard contents and the exact set of monitored job IDs.

Five configurations rotate through all five positions. Each percentage uses the median for each configuration within each case, then the median of those percentage changes across the indicated cases. The two repeats are reported separately. Tests ran on a shared macOS host with PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. These are synthetic loopback jobs. The numbers omit production handlers, cross-zone latency, TLS overhead, packet headers and replication.

Standalone tests ran with both clients on Laravel 12.78 and 13.48. Three-primary Redis Cluster tests used Laravel 13.48. [History checks](../tests/history.php) exercise monitored and silenced indexes, monitoring changes, expired records, binary tags and different retention periods. [Permission checks](../tests/tag-permissions.php) cover separate ACL selectors, denied membership reads, equal retention and a damaged monitored index. Tests also covered memory pressure, receipt replay and mixed-process encrypted dispatch, release and drain with v0.3.0 and `c7cb000`.

## Reproduce

Rebuild all three tables from the recorded batches with Python 3.10 or later.

```bash
set -eu
work=$(mktemp -d)
for mode in completion completion-retest completion-tagless-retest
do
    python3 benchmarks/counters.py "results/$mode.jsonl" "$work/$mode.csv" "--$mode"
    cmp "results/$mode.csv" "$work/$mode.csv"
done
```

For a fresh run, use the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. The driver fingerprint is `f213231701aa0aef994c236bc4e1c1aa87ad91c2892fa65e48d51c449fa06182`. Run from a checkout with the comparison commits.

**These benchmarks clear database 0 and the Redis script cache.** Start a dedicated disposable loopback Redis on port 16386 with a private Unix socket. Set `jobs_socket` to that socket and run in Bash.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 c7cb000
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
for mode in completion completion-retest completion-tagless-retest
do
    python3 benchmarks/counters.py "$work/$mode.jsonl" "$work/$mode.csv" "--$mode" \
        --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/c7cb000" --run-id "$id"
done
```
