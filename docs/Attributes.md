# Queue attributes and worker memory

Laravel 13 checks a job for settings such as tries and timeout when it builds a payload. In [the previous build](DispatchCost.md), even one attribute meant repeating the entire search for every setting. The driver now records which attributes a job class has in one integer. It checks the class, its direct traits and each parent. Laravel still decides which value wins, calls magic accessors and constructs declared attributes on each dispatch. The table clears before a 129th job class is added. No job, resolved value or attribute instance stays in it.

No job edits, configuration flags or changes to stored bytes are required. The optional [IQ4 format](Metadata.md#rollout) has its own reader-first deployment requirements.

## Horizon results

The driver completed more jobs per second than v0.3.0 in all 16 workloads. With default settings the gains ranged from 4.29% to 23.16%. With IQ4 and encrypted command packing they ranged from 8.79% to 24.34%. Even the fastest case fell well short of a 99.99% gain.

The new lookup saved CPU when building annotated payloads in isolation, but the effect on the full Horizon path was mixed. Compared with `89174d1`, default throughput rose in 7 of 16 cases and IQ4 throughput rose in 8. The largest drop was 7.17% on unmonitored 4 KiB encrypted Predis jobs with IQ4. The five samples ranged from 696 to 826 jobs/s on this build and 765 to 825 on the previous one. A [10,000-job repeat](../results/attribute-retest.csv) with 400 jobs per batch instead of 100 still showed a 3.17% throughput drop for IQ4 versus the previous IQ4 build, with 2.69% higher total PHP CPU despite 1.38% lower dispatch CPU. It remained 11.36% faster than v0.3.0. With default settings the repeat was 5.61% faster than the previous build. These runs on a shared host do not establish a consistent throughput gain from this change alone.

| Build and comparison | Jobs/s | Dispatch PHP CPU | PHP CPU | Redis CPU | PHP peak | Traffic | Queued bytes | Retained bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default vs 89174d1 | −0.22% | +1.03% | +0.85% | −0.28% | ≈0% | ≈0% | ≈0% | ≈0% |
| IQ4 vs 89174d1 with IQ4 | +0.13% | −0.16% | +0.13% | +0.24% | ≈0% | ≈0% | ≈0% | ≈0% |
| Default vs v0.3.0 | +15.73% | −12.35% | −16.08% | −10.41% | −12.18% | −6.16% | −0.61% | ≈0% |
| Default vs v0.3.0, encrypted | +12.65% | −9.90% | −12.79% | −10.20% | −23.68% | −4.65% | −0.49% | ≈0% |
| Default vs v0.3.0, plain | +15.84% | −15.06% | −18.89% | −10.73% | −10.76% | −6.51% | −0.84% | −0.01% |
| Default vs v0.3.0, monitored | +11.79% | −13.35% | −15.44% | −9.16% | −17.88% | −24.00% | −0.65% | +0.03% |
| Default vs v0.3.0, unmonitored | +16.32% | −12.20% | −16.19% | −11.55% | −11.99% | −6.05% | −0.61% | ≈0% |
| Default vs v0.3.0, Predis | +16.51% | −12.17% | −15.05% | −11.34% | −10.76% | −46.04% | −0.61% | ≈0% |
| Default vs v0.3.0, PhpRedis | +15.63% | −12.35% | −18.89% | −10.41% | −16.05% | −4.65% | −0.62% | ≈0% |
| IQ4 vs v0.3.0 | +15.51% | −12.38% | −15.58% | −11.69% | −12.68% | −38.69% | −22.33% | −16.47% |
| IQ4 vs v0.3.0, encrypted | +12.26% | −10.84% | −10.13% | −12.77% | −23.68% | −44.15% | −28.11% | −23.86% |
| IQ4 vs v0.3.0, plain | +15.66% | −15.37% | −17.44% | −11.30% | −11.62% | −17.07% | −0.85% | −0.02% |
| IQ4 vs v0.3.0, monitored | +11.80% | −12.44% | −15.34% | −8.85% | −17.88% | −44.98% | −14.39% | −11.73% |
| IQ4 vs v0.3.0, unmonitored | +15.66% | −12.38% | −15.58% | −12.88% | −12.68% | −38.69% | −22.33% | −16.47% |
| IQ4 vs v0.3.0, Predis | +14.31% | −12.49% | −13.45% | −12.66% | −12.12% | −57.86% | −22.31% | −16.45% |
| IQ4 vs v0.3.0, PhpRedis | +15.51% | −12.33% | −17.12% | −11.41% | −16.05% | −25.38% | −22.33% | −16.53% |

The first two rows isolate the change from `89174d1`. Comparisons with v0.3.0 include all intervening optimizations. Default means compact metadata and command packing are off. IQ4 enables both. Every run uses Zstd level 3 with a 1 KiB threshold, compression for encrypted jobs and compact Horizon history.

The [43,500-job run](../results/attributes.csv) uses a job with `#[Tries(4)]`, `#[Timeout(12)]` and a magic getter returning 2 for `maxExceptions`. The untimed verification checks all three settings on the decoded frames and completed Horizon records. PhpRedis and Predis each ran plain and encrypted jobs with 256 B and 4 KiB catalog fields and 64 KiB mixed fields without monitored tags, plus a monitored 4 KiB catalog case. Five configurations cycled through five orders. The table reports medians of per-case percentage changes, comparing median runs within each case.

Throughput and CPU cover dispatch and drain. Dispatch CPU is part of total PHP CPU. PHP peak is the larger incremental heap peak of those phases per batch. Queued memory includes Redis keys for both queue and Horizon. Retained memory covers remaining keys after completion. Traffic includes one full dashboard read per job. These synthetic tests omit production handlers, cross-zone latency, TLS, network headers and replication. Use the [raw samples](../results/attributes.jsonl) to weight cases by your own job mix before estimating bandwidth costs.

### Total Redis traffic

For bandwidth planning, the following table divides the actual client bytes by the number of jobs in each group, including both clients, encryption modes and all repeats. Each configuration ran 8,700 jobs. Large jobs contribute disproportionately to the total. This is why the percentage for all jobs differs from the median across cases.

| Input field | v0.3.0 B/job | Default B/job | IQ4 B/job | IQ4 vs v0.3.0 |
| --- | ---: | ---: | ---: | ---: |
| 256 B | 12,184 | 7,646 | 6,038 | −50.44% |
| 4 KiB | 15,819 | 10,882 | 8,506 | −46.23% |
| 64 KiB | 182,936 | 178,397 | 129,022 | −29.47% |
| All jobs | 37,616 | 32,872 | 24,278 | −35.46% |

The reference already compresses jobs and dashboard data. These percentages apply to this workload on v0.3.0. For a migration from stock Laravel, see the [stock Horizon comparison](../BENCHMARK.md). Neither baseline predicts a production bandwidth bill without job sizes, encryption mix and dashboard read frequency.

## PHP payload creation

The [separate benchmark](../results/attributes-build.csv) measures 324,000 payload builds with 256-byte inputs across three builds. It checks the command and settings before and after each sample. Each row uses six samples per build with 3,000 iterations each. This isolates serialization and Laravel metadata work before outer JSON, compression, Redis or Horizon.

| Job | CPU µs on 89174d1 | CPU µs now | CPU vs 89174d1 | Payloads/s vs 89174d1 | CPU vs v0.3.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain | 3.055 | 3.146 | +2.96% | −2.94% | −42.32% |
| Inherited Queueable | 7.616 | 7.860 | +3.20% | −3.10% | −38.92% |
| Encrypted Queueable | 14.409 | 14.573 | +1.13% | −1.11% | −28.08% |
| Tries and timeout properties | 9.957 | 9.486 | −4.73% | +4.96% | −33.85% |
| Tries and timeout attributes | 13.827 | 10.186 | −26.33% | +35.74% | −27.81% |
| Magic getter | 6.326 | 5.603 | −11.43% | +12.90% | −13.77% |

Plain, inherited and encrypted payloads took 0.09–0.24 µs more PHP CPU than on `89174d1`. Warm incremental heap peaks were identical across builds for all six classes. These timings exclude initial reflection and retained tables.

The [worker heap test](../results/attributes-cache.csv) rotates through 257 distinct classes with tries and timeout attributes. It checks every value and verifies each job can be garbage collected. After warming all classes and starting with one cache entry, adding 127 classes grew the heap by 7,872 bytes on both builds. The next insertion returned both to 32 bytes over baseline. The second rotation peaked at 7,904 bytes on both. This measures warm heap growth, excluding the fixed lookup table, class definitions and process RSS. Workloads cycling through more than 128 classes can incur repeated reflection costs.

## Compatibility

Standalone tests passed on Laravel 12.78 and 13.48 with both Redis clients. Laravel 12 skips queue attribute resolution. On Laravel 13, [520 checks](../tests/attributes.php) compared values and magic access order with Laravel, including inheritance, mixed-case names, traits, custom attributes and changing properties. Both clients passed three-primary Redis Cluster, migration and Horizon history checks on Laravel 13.48. Mixed-process tests dispatched, released and drained encrypted jobs in both directions with v0.3.0 using compatible formats and `89174d1` using packed IQ4.

## Reproduce

Rebuild the summaries from the included samples with Python 3.10 or later.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/attributes.jsonl "$work/jobs.csv" --attributes
cmp results/attributes.csv "$work/jobs.csv"
python3 benchmarks/payload-build.py --attributes results/attributes-build.jsonl "$work/build.csv"
cmp results/attributes-build.csv "$work/build.csv"
python3 benchmarks/counters.py results/attribute-retest.jsonl "$work/retest.csv" --attribute-retest
cmp results/attribute-retest.csv "$work/retest.csv"
```

The live comparison ran locally on macOS with PHP 8.5.13, Laravel 13.48, Horizon 5.52, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. Use the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. The driver fingerprint is `f89ef1d29fc0d1469dcaf78ae9b4b6c8ce2a5e7282597a1d2539ebe9e549a3ae`. Run from a checkout containing the comparison commits.

**The Horizon test clears database 0 and the script cache.** Use a dedicated disposable Redis bound to loopback on port 16386. Set `jobs_socket` to that server's private Unix socket. The first two benchmarks need no Redis connection.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 89174d1
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
sources=(--horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/89174d1")
python3 benchmarks/attribute-cache.py --horizon "$stock" --previous "$work/89174d1"
python3 benchmarks/payload-build.py --attributes "$work/build.jsonl" "$work/build.csv" "${sources[@]}"
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/counters.py --attributes "$work/jobs.jsonl" "$work/jobs.csv" \
    "${sources[@]}" --run-id "$id"
python3 benchmarks/counters.py --attribute-retest "$work/retest.jsonl" "$work/retest.csv" "${sources[@]}" --run-id "$id"
```
