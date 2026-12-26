# CPU cost of dispatching Laravel jobs

This report covers `89174d1`. The [follow-up on annotated jobs](Attributes.md) replaces the boolean cache described here and measures the cost for plain jobs again.

The driver now skips repeated attribute lookups when a job class, its parents and their direct traits have no attributes and the job has no magic getter or `__isset`. Each lookup still checks the current instance. If the requested property exists, Laravel decides its value. This keeps changes to tries, delay and timeout visible when the next job uses the same class. The worker retains a boolean for each of up to 128 class names and clears that table before adding another class. It stores no job objects or resolved settings.

The [IQ4 writer](Metadata.md) now builds the ordered list first and replaces its data entry there. The previous writer also copied the associative payload. Jobs with an unrecognized layout skip the extra reference scan and keep their existing format. No new flag or wire version is required. Readers of IQ4 still need the [reader-first rollout](Metadata.md#rollout).

## Effect on Horizon

In the [43,500-job comparison](../results/dispatch-cost.csv), dispatch PHP CPU fell in 12 of 16 default cases and 13 of 16 IQ4 cases compared with the preceding build, `16a2eb3`. Median end-to-end throughput changed by less than 1% in either direction. The PHP saving is a small share of the cost of a completed job.

Default here means IQ4 and encrypted packing off. Both configurations use Zstd level 3, a 1 KiB threshold, encrypted compression and compact Horizon history. The IQ4 rows also enable encrypted packing. Do not attribute the cumulative improvements over v0.3.0 to the attribute lookup change alone.

| Current settings and reference | Jobs/s | Dispatch PHP CPU | Total PHP CPU | Redis CPU | PHP peak | Client traffic | Queued memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default vs 16a2eb3 | −0.65% | −1.33% | +0.10% | +0.04% | unchanged | ≈0% | ≈0% |
| IQ4 vs 16a2eb3 with IQ4 | +0.21% | −1.08% | −0.31% | +0.46% | unchanged | ≈0% | ≈0% |
| Default vs v0.3.0 | +12.71% | −13.27% | −12.82% | −10.48% | −12.18% | −6.17% | −0.61% |
| IQ4 vs v0.3.0 | +13.94% | −14.49% | −12.46% | −11.56% | −12.68% | −38.73% | −21.95% |
| IQ4 vs v0.3.0, PhpRedis | +15.54% | −14.49% | −14.86% | −11.58% | −16.05% | −25.45% | −21.95% |
| IQ4 vs v0.3.0, Predis | +13.48% | −12.96% | −10.66% | −11.43% | −12.12% | −57.93% | −21.94% |
| IQ4 vs v0.3.0, encrypted | +14.28% | −9.59% | −10.66% | −13.51% | −23.68% | −44.15% | −28.62% |
| IQ4 vs v0.3.0, unmonitored | +15.17% | −14.49% | −13.22% | −12.95% | −12.68% | −38.73% | −22.29% |
| IQ4 vs v0.3.0, monitored | +10.05% | −11.42% | −11.00% | −8.34% | −17.88% | −45.05% | −14.39% |

On the four 256-byte cases, median dispatch PHP CPU fell 1.40% with default writes and 1.80% with IQ4 relative to the previous build under the same settings. Throughput changed by +0.04% and +0.08% respectively. With IQ4, the small plain Predis case gained 3.47% in throughput but the small encrypted PhpRedis case lost 0.86%. These timings vary on a shared machine.

With IQ4 enabled, all 16 cases processed more jobs per second than v0.3.0. The median gain was 86.05 percentage points short of the 99.99% target. Retained Redis memory fell 16.45%. The default improved throughput in 15 of 16 cases and retained memory was essentially unchanged.

## Monitored jobs

The initial default result for a monitored 4 KiB encrypted PhpRedis job was 3.18% slower than v0.3.0 and 13.16% slower than `16a2eb3`. We [repeated all four monitored cases](../results/dispatch-retest.csv) with 375 jobs per batch instead of 125. These 37,500 additional jobs are separate from the table above.

The larger repeat gave 624.0 jobs/s for that default PhpRedis case, versus 569.4 on v0.3.0 (+9.58%) and 631.3 on the previous build (−1.15%). Across all four monitored cases, median default throughput was 14.92% above v0.3.0 and 0.12% above the previous build. With IQ4, those changes were +13.62% and −0.47%. The repeat did not reproduce the initial drop against v0.3.0. The two runs give little evidence of a consistent end-to-end speedup over the previous build.

## PHP payload creation

The [isolated run](../results/payload-build.csv) times Laravel's payload array construction, including UUID creation, serialization and optional encryption. Each of six class shapes ran 3,000 iterations per sample across all six orders of v0.3.0, `16a2eb3` and this build. The benchmark checks the serialized command and queue settings before and after each sample. The 324,000 constructions exclude outer JSON, Redis, the queue codec, workers and Horizon. These timings cannot be used as a queue throughput estimate.

| Job class | Previous PHP µs | Current PHP µs | CPU change | Payloads/s change |
| --- | ---: | ---: | ---: | ---: |
| Plain object | 4.49 | 3.06 | −31.80% | +46.59% |
| Inherited job using Queueable | 11.59 | 7.63 | −34.14% | +51.84% |
| Encrypted Queueable | 19.08 | 14.34 | −24.84% | +33.06% |
| Queueable with tries and timeout properties | 13.22 | 10.00 | −24.36% | +32.23% |
| Queueable with PHP attributes | 13.09 | 13.90 | +6.17% | −5.83% |
| Magic property access | 5.63 | 6.21 | +10.23% | −9.30% |

The last two classes take the full Laravel path after the guard. They cost roughly 0.6–0.8 µs more per payload than the previous build. Incremental peak heap stayed the same in all six cases. The test queues were warm, so this excludes first-use reflection and the retained class-name table. Production results depend on the job mix.

## Method and compatibility

The fixture ran locally on macOS with PHP 8.5.13, Laravel 13.48, Horizon 5.52, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. The Horizon matrix used 256-byte and 4 KiB catalog fields and 64 KiB mixed fields on queues without monitored tags, plus a monitored 4 KiB catalog case. Both clients ran all four cases with plain and encrypted commands. Each configuration took each position once in five rotated orders. Each table entry uses the median percentage change across cases after taking the median for each configuration within each case.

CPU and throughput cover dispatch and drain. Dispatch CPU is a subset of total PHP CPU. Peak PHP is the higher incremental heap peak of dispatch and drain. Memory is the sum of queue and dashboard Redis key sizes. Client bytes include one dashboard read per job, excluding TLS, replication and network headers. These were synthetic jobs without production handlers or cross-zone latency.

The [attribute checks](../tests/attributes.php) compare results and magic access against Laravel and verify job instances are released. Tests include inherited and trait attributes, overridden properties, dynamic properties, false, zero, missing values and delays. Both transports passed standalone and Cluster tests. Mixed-process checks dispatched, released and completed encrypted jobs between the new driver and `16a2eb3` with packed IQ4, and between the new driver and v0.3.0 with compatible writes in both directions. The Laravel 12 compatibility lane was not run locally. Bulk dispatch still checks the installed Redis queue for attribute support before using it.

## Reproduce

Rebuild the tables offline with Python 3.10 or later.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/dispatch-cost.jsonl "$work/jobs.csv" --dispatch-cost
cmp results/dispatch-cost.csv "$work/jobs.csv"
python3 benchmarks/payload-build.py results/payload-build.jsonl "$work/build.csv"
cmp results/payload-build.csv "$work/build.csv"
python3 benchmarks/counters.py results/dispatch-retest.jsonl "$work/retest.csv" --dispatch-retest
cmp results/dispatch-retest.csv "$work/retest.csv"
```

For fresh runs use the [locked Horizon fixture](../TESTING.md#prepare-the-test-app), set `stock` to its absolute path and use driver fingerprint `2f6a3f5e5441286257a94ee4e850d31ca284e00c488d9227fba1a28665a0878e`. Start an isolated loopback Redis on port 16386 with a private Unix socket at `jobs_socket`. **The Horizon benchmark clears database 0 and the script cache.** Run the following in Bash from the repository root.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 16a2eb3
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
sources=(--horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/16a2eb3")
python3 benchmarks/payload-build.py "$work/build.jsonl" "$work/build.csv" "${sources[@]}"
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
for mode in dispatch-cost dispatch-retest
do
    python3 benchmarks/counters.py "$work/$mode.jsonl" "$work/$mode.csv" \
        "--$mode" "${sources[@]}" --run-id "$id"
done
```

For the [mixed-process checks](Counters.md#reproduce), pass `--metadata` to all three invocations of `tests/counter-interop.php` only when both versions support IQ4. Use the current consumer for both release and drain when testing an older producer, then reverse the roles.
