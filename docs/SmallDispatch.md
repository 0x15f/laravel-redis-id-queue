# Small job dispatch

With 256-byte fields, the producer used **2.05% less PHP CPU** per job than `2640032`. The median across 16 workloads was 0.34% faster for enqueue and 0.27% slower for enqueue plus drain. These differences were small relative to timing variation. The change made no meaningful difference to network traffic or peak heap across the whole job lifecycle. It needs no configuration, reader upgrade or changes to existing jobs.

## What changed

Laravel builds a payload array and encodes it for dispatch events. The driver used to parse that JSON again for payloads under 4,096 bytes. It now reuses the original array if the data will round-trip unchanged. The existing [dispatch checks](../src/IdQueue.php) reject references, floating-point values, objects, top-level integer keys and nested metadata outside the standard data array. After-commit callbacks still use the immutable snapshot when the original array has been released.

For Horizon, a short ASCII payload can also reuse the original JSON and append the new fields. For small payloads the [Horizon builder](../src/PendingPayload.php) checks the whole string once for ASCII eligibility, skipping the separate prefix check used on larger jobs. Unicode and overwritten keys retain Horizon's escaping rules. Encryption and the Redis format stay unchanged.

### Producer and worker results

Changes are medians of per-workload percentage differences from `2640032`. CPU is time per job. PHP peak is incremental heap, taking the larger of the enqueue and drain phases. Jobs/s covers enqueue and drain. All rows except the control group use 256-byte fields.

| Input | Cases | Enqueue PHP CPU | Enqueue/s | PHP CPU | Redis CPU | PHP peak | Jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All small | 16 | −2.05% | +0.34% | −0.64% | +0.77% | ≈0% | −0.27% |
| Immediate | 12 | −2.82% | +1.11% | −0.82% | +0.77% | ≈0% | −0.27% |
| Delayed | 4 | −1.56% | +0.20% | −0.09% | +0.28% | ≈0% | −0.43% |
| No tags | 8 | −1.57% | −0.04% | −0.64% | +1.25% | ≈0% | −1.27% |
| Unmonitored tag | 4 | −5.80% | +2.87% | −3.05% | −1.80% | −0.01% | +1.29% |
| Monitored tag | 4 | −2.05% | +1.01% | +0.01% | +1.11% | +0.01% | −0.73% |
| Encrypted | 8 | −3.41% | +1.43% | −1.52% | +0.85% | ≈0% | −0.45% |
| Plain | 8 | −1.37% | +0.34% | +1.21% | +0.70% | ≈0% | −0.27% |
| Larger controls | 8 | −1.05% | −0.50% | +0.73% | +2.27% | ≈0% | −1.84% |

Thirteen of the 16 small cases used less producer CPU. Eight finished faster. Jobs/s ranged from −4.19% to +4.40%. Median producer peak heap rose 0.10%. The larger controls are useful for judging noise because their dispatch path is unchanged.

### Cumulative results against v0.3.0

Both newer builds use [inline push](InlinePush.md), which accounts for most of the traffic improvement. The baseline also uses Zstd level 3 and compact Horizon history. Traffic includes requests and replies for the queue and one full dashboard read per job. Queued and retained memory are based on key sizes.

| Workload | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued | Retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 24 | +28.82% | −18.00% | −25.48% | −0.83% | −26.16% | −0.76% | +0.01% |
| Small | +29.45% | −18.49% | −25.82% | −0.66% | −38.82% | −0.78% | +0.02% |
| Small immediate | +32.33% | −18.99% | −28.21% | −0.65% | −41.04% | −0.78% | +0.02% |
| Small encrypted | +28.73% | −18.50% | −26.58% | −0.65% | −38.82% | −0.76% | +0.03% |
| Larger controls | +28.27% | −14.76% | −25.48% | −7.25% | −26.16% | −0.24% | ≈0% |

All 16 small cases finished faster than v0.3.0, ranging from +19.08% to +46.92%. Producer peak heap for these cases rose 3.54%. Neither the 90% bandwidth target nor the 99.99% improvements were reached.

### Cost of preparing a single Horizon payload

The [isolated measurement](../benchmarks/small-payload.php) begins after serialization and JSON creation. Both paths receive identical input. It excludes Redis, compression, event dispatch and handler time. These figures show why the overall results are smaller than the savings during this step. The [raw timings](../results/small-payload.csv) include empty and 1,024-byte fields. Values below are medians of eight batches of 2,500 calls per method.

| 256-byte field | Parse JSON, µs | Check and reuse, µs | Extra heap in bytes, before → after |
| --- | ---: | ---: | ---: |
| Plain ASCII | 3.60 | 1.88 | 7,352 → 2,632 |
| Encrypted | 4.03 | 1.92 | 7,736 → 3,272 |
| Unicode | 3.99 | 3.03 | 7,352 → 5,608 |
| Nested metadata | 3.85 | 4.94 | 7,792 → 7,792 |

Nested metadata still needs JSON normalization. In this case the eligibility check cost about 1.1 µs extra. Applications adding nested payloads through hooks should measure that cost.

## Why dashboard reads still use a pipeline

A separate [experiment](../benchmarks/dashboard-pages.py) used one Lua call per page to avoid repeating the field list in 25 separate HMGET requests. This reduced median request bytes by 77.54%, but replies still carried the complete payload. Total dashboard bytes fell 6.80% and total lifecycle traffic fell only 1.95%. Redis CPU during reads rose **59.41%** and read throughput fell 4.71%. All 24 cases used more Redis CPU. The largest encrypted mixed pages crossed the 1 MiB threshold and had to repeat work in the ordinary pipeline. Those two cases sent more traffic.

The [prototype](../benchmarks/dashboard-pages.patch) is a benchmark fixture only. The production repository retains the original pipeline. The [CSV](../results/dashboard-pages.csv) and [raw data](../results/dashboard-pages.jsonl) cover 12,960 jobs across three builds. The measurements count warm script calls and repeated hash reads. The prototype adds no deployable setting.

## Method

The [dispatch harness](../benchmarks/small-dispatch.py) covers 21,600 jobs in 360 batches of 60. The 16 small cases ran all six orders of three builds. The eight 4 KiB and 64 KiB controls ran three rotations. The [CSV](../results/small-dispatch.csv) gives per-case medians and the [raw samples](../results/small-dispatch.jsonl) include the source fingerprints. Each batch checks command hashes, first attempts, completion, pending history, dashboard order, metrics, tags and timer cleanup. Both comparisons use synthetic jobs with Zstd level 3, a 1,024-byte threshold, encrypted compression enabled and IQ4 and packing disabled.

Local measurements used macOS, PHP 8.5.13, Laravel 13.48, Horizon 5.52, PhpRedis 6.3, Predis 3.8.2 and Redis 8.2.3 on loopback. PHP heap excludes RSS and native allocations. Shared host timing, synthetic jobs and local Redis cannot predict production latency, cross-zone routing or bandwidth bills. Replication and transport headers are excluded.

The local suite passed with Laravel 12.78 and 13.48 on both Redis clients, including transaction and event checks. Separate producer and worker processes exchanged small encrypted jobs with v0.3.0 and `2640032` in both directions. IQ4 was tested only with the newer readers. Three-primary Cluster, script recovery, memory pressure, ACL and missing decoder checks passed. PHP 8.4 was unavailable locally, so the runtime checks here cover PHP 8.5 only.

## Reproduce

Replay the saved data with Python 3.10+ from the package root.

```bash
set -eu
work=$(mktemp -d)
for dataset in small-dispatch dashboard-pages; do
 python3 "benchmarks/$dataset.py" "results/$dataset.jsonl" "$work/$dataset.csv"
 cmp "results/$dataset.csv" "$work/$dataset.csv"
done
```

For a live run, set `stock` to the [Horizon Testbench checkout](../TESTING.md#prepare-the-test-app). The isolated PHP benchmark does not use Redis. The other two commands require the matching Git history and a **disposable Redis on loopback port 16386**. Set `jobs_socket` to that instance's private Unix socket. The harness checks the run ID and clears database 0 and the script cache. The dashboard experiment applies its patch only to a temporary copy of `2640032`.

```bash
set -eu
work=$(mktemp -d)
php benchmarks/small-payload.php "$stock" > "$work/micro.csv"
for ref in v0.3.0 2640032; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
for dataset in small-dispatch dashboard-pages; do
    python3 "benchmarks/$dataset.py" "$work/$dataset.jsonl" "$work/$dataset.csv" \
        --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/2640032" --run-id "$id"
done
```
