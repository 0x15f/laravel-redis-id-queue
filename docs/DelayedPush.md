# Schedule a job and save its Horizon record in one Redis call

For delayed jobs, enabling `ID_QUEUE_INLINE_PUSH` now sends the body once to Redis. Compared with the same option in `dea1bb6`, **dispatch throughput rose 25.05%** and dispatch traffic fell 43.92% across 20 delayed workloads. The median gain in jobs processed per second was 7.86%. This change alone had little effect on memory.

## What changed for delayed jobs

The producer used to send the body to Horizon and then send it again with the job's scheduled time. The combined script now receives the absolute timestamp along with the body. Once warmed, all 20 delayed cases went from two enqueue scripts to one. The 12 immediate controls already used one script. Both builds used the same job format and compression settings.

The first five percentages cover dispatch only. Jobs/s includes workers. Total traffic includes a full dashboard read per job. A negative number means a decrease. “Faster” counts cases with a higher dispatch rate.

| Cases | Faster | Pushes/s | PHP CPU | Redis CPU | PHP peak | Push traffic | Jobs/s | Total traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All delayed | 20/20 | +25.05% | −2.30% | −35.37% | +0.07% | −43.92% | +7.86% | −16.43% |
| No tags | 8/8 | +27.14% | −1.88% | −43.11% | ≈0% | −46.35% | +5.78% | −17.68% |
| Unmonitored tag | 8/8 | +22.43% | −2.30% | −32.36% | +1.45% | −45.03% | +7.34% | −17.11% |
| Monitored tag | 4/4 | +22.31% | −5.65% | −25.09% | +0.58% | −40.66% | +9.60% | −15.00% |
| Encrypted | 10/10 | +18.32% | −2.23% | −35.43% | ≈0% | −44.58% | +5.91% | −16.57% |
| Plain | 10/10 | +28.58% | −2.36% | −34.30% | +1.16% | −40.20% | +9.20% | −14.10% |
| PhpRedis | 10/10 | +21.71% | −1.77% | −34.27% | +0.27% | −43.91% | +7.86% | −16.43% |
| Predis | 10/10 | +25.78% | −3.29% | −35.46% | +0.07% | −43.92% | +7.19% | −16.43% |
| 256 B | 4/4 | +29.39% | −4.29% | −30.76% | +5.59% | −39.11% | +8.30% | −13.75% |
| 4 KiB | 8/8 | +29.40% | −4.22% | −35.33% | +0.58% | −41.72% | +8.55% | −15.20% |
| 64 KiB | 8/8 | +13.38% | −1.91% | −37.12% | ≈0% | −49.20% | +4.23% | −19.52% |
| Immediate controls | 4/12 | −1.10% | +0.21% | +1.09% | ≈0% | ≈0% | +0.21% | ≈0% |

Dispatch throughput improved 8.72% to 36.48% on delayed jobs. The 256 B cases had a 5.59% increase in median producer peak heap. On immediate jobs the median push rate fell 1.10%, while total jobs/s rose 0.21%. These controls show the scale of small timing differences on this machine.

Nineteen of the 20 delayed cases improved end to end. A **64 KiB encrypted catalog job without tags on PhpRedis** went from 456 to 496 pushes/s and 30,062 to 15,351 bytes per push, yet total throughput fell 2.35% from about 170 to 166 jobs/s. For a 64 KiB encrypted mixed job with an unmonitored tag on the same client, traffic across all phases dropped from 283,429 to 227,132 bytes per job and throughput rose from 124 to 131 jobs/s.

## Comparison with v0.3.0

Both builds below include earlier optimizations. The baseline already compresses eligible jobs. “Faster” here counts cases with higher throughput for enqueue and drain. Storage columns refer to Redis key memory before and after processing.

### Current with inline push enabled

| Cases | Faster | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued | Retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 32/32 | +29.78% | −17.48% | −26.30% | −11.91% | −24.41% | −0.45% | ≈0% |
| Delayed | 20/20 | +29.78% | −18.17% | −26.30% | −17.33% | −21.47% | −0.44% | ≈0% |
| Immediate | 12/12 | +29.82% | −15.12% | −26.60% | −2.80% | −26.16% | −0.61% | ≈0% |
| No monitored tags | 28/28 | +28.32% | −16.34% | −25.50% | −11.91% | −24.41% | −0.45% | ≈0% |
| Encrypted | 16/16 | +23.05% | −13.00% | −25.95% | −17.33% | −23.88% | −0.44% | +0.01% |
| Large | 12/12 | +27.25% | −20.39% | −25.85% | −19.54% | −24.41% | −0.05% | ≈0% |

### Current with additional options enabled

| Cases | Faster | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued | Retained |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 32/32 | +43.64% | −17.20% | −35.99% | −19.74% | −55.62% | −32.25% | −26.81% |
| Delayed | 20/20 | +43.86% | −18.21% | −35.94% | −30.20% | −57.42% | −32.11% | −26.46% |
| Immediate | 12/12 | +42.16% | −14.83% | −36.17% | −3.91% | −51.76% | −33.74% | −27.28% |
| No monitored tags | 28/28 | +42.16% | −16.98% | −35.90% | −30.20% | −55.62% | −33.71% | −27.09% |
| Encrypted | 16/16 | +32.33% | −14.52% | −37.03% | −19.74% | −61.24% | −35.19% | −27.30% |
| Large | 12/12 | +42.32% | −27.12% | −36.15% | −39.18% | −52.98% | −22.52% | −21.40% |

Compared with v0.3.0, the tuned configuration increased throughput by 26.15% to 75.94% and reduced total traffic by 25.25% to 70.31%. Including the dashboard read in the timer, median throughput rose 41.11%. Neither the 90% bandwidth target nor the 99.99% improvement goal was reached.

Compared with the current build using inline push alone, the tuned configuration increased throughput in all 32 cases. The median increase was 9.67%. It also raised PHP CPU in 12 cases and peak heap in eight. The largest peak increase was 9.12% for a delayed, encrypted 4 KiB catalog job on PhpRedis. Use the per-case results when deciding which features to enable.

## What 10 TB could mean

For the exact mix tested, adding the measured traffic across all batches gives 529,880,429 bytes for v0.3.0, 389,439,102 bytes for the current configuration and 257,869,099 bytes for the tuned configuration. This weights larger payloads more heavily than the median percentages above. **10 TB on v0.3.0 would scale to 7.35 TB or 4.87 TB**, respectively, if all three phases cross zones with that mix. If only enqueue and drain cross zones, 10 TB on those links would scale to 4.26 TB with the tuned settings. If the starting point is already `dea1bb6` and all traffic is delayed jobs in the tested proportions, 10 TB across all three phases would scale to 8.08 TB with this change alone.

These are estimates from local Redis protocol bytes. The actual mix, bytes crossing each link, replication setup and dashboard usage determine production savings.

## Compatibility checks

The [inline tests](../tests/inline-push.php) passed on Laravel 12.78 and 13.48 with both clients, including absolute and relative deadlines after commit, rollback, the epoch, encrypted delivery, observer veto, missing markers and damaged Redis indexes. [Pressure tests](../tests/pressure.php) exercised Redis memory limits and split permissions. The [Cluster suite](../tests/cluster.php) passed on three primaries with the option both enabled and disabled. Cluster continues to use separate writes.

## Deploying it

The existing [inline push option](InlinePush.md) is off by default. If it is already on, upgrading producers also enables eligible delayed jobs. No worker upgrade, new frame type, or changes to job classes are needed for this change alone. Restart long-running producers after changing cached configuration.

Use `ID_QUEUE_INLINE_PUSH=true` only for a stable standalone database shared by the queue and compact Horizon history, with the stock pending listener. The first dispatch on a client writes a short-lived marker to check that the two connections can see the same keys. A producer opening a new connection per job may pay more for the marker than it saves. Compare dispatch latency and traffic per job with the option off before rolling it out. To revert, disable the flag and refresh configuration and producers. Jobs already scheduled stay readable.

* Laravel computes the score at publication. An integer delay of 30 seconds starts when the transaction commits. A calendar deadline stays fixed. A delay of zero still uses the delayed set, so the worker raises the migration event and no early wake-up is sent. Like other delayed jobs, tied scores have no dispatch-order guarantee.
* The [driver](../src/IdQueue.php) accepts integer delays and the standard PHP date and interval classes. It also recognizes Laravel Carbon, Carbon and CarbonImmutable. Other types, including application subclasses, keep separate writes. Custom classes can run code when Laravel reads the time. Existing exclusions for raw pushes, receipts, extra pending listeners, frames over 1 MiB and Redis Cluster still apply.
* The [combined script](../src/InlinePush.php) still writes the pending record first. A later queue error can leave pending history. A missing marker or a definite permission rejection before any script writes permits the normal path. The driver does not retry an ambiguous result. Jobs still require idempotent handlers.
* Redis keeps an independent copy in each location. The change saves traffic and a round trip. It does not deduplicate stored job bodies.

## How the comparison was run

The [benchmark](../benchmarks/delayed-push.py) runs 32 cases with four configurations. Each case uses 60 jobs per batch and four rotations, with each configuration appearing once in each position. The [CSV](../results/delayed-push.csv) reports the median for each case and configuration. Tables use the median percentage change of paired case medians, so each case has equal weight. The [raw batches](../results/delayed-push.jsonl) include Redis script counts and memory samples.

| Build | Settings |
| --- | --- |
| v0.3.0 | Compact Horizon history, Zstd level 3, 1,024-byte compression threshold, encrypted compression enabled |
| Previous | `dea1bb6` with the same settings and inline push enabled. Only immediate jobs qualify |
| Current | Same settings as previous. Immediate and delayed jobs qualify |
| Tuned | Current plus IQ4 compact metadata, encrypted packing, sparse counters, deferred Laravel and Horizon payloads, migration window and inline metrics. Omits raw dashboard timestamps |

The tuned configuration is a separate experiment. [IQ4 and packing](Metadata.md) require compatible readers. [Lazy dispatch](LazyDispatch.md) and [lazy events](Worker.md) need PHP 8.4+ and compatible listeners. The [migration window](MigrationWindow.md) retains up to 1 MiB of frame data per active connection per worker. [Inline metrics](InlineMetrics.md) changes when timing is sampled. See [history](History.md) before omitting raw timestamps. Keep notifications on for blocking workers. All four configurations here kept them on.

The local machine ran PHP 8.5.13, Laravel 13.48, Horizon 5.52, PhpRedis 6.3, Predis 3.8.2 and Redis 8.2.3 over loopback. The fixture warms the script cache and preserves the marker with its original expiry. The measured delayed jobs use `later(0)` to include migration without a sleep. The timed worker checks each payload hash and rejects duplicate or missing executions. A separate check verifies admission to the correct Redis structure, agreement between stored bodies, migration before first reservation, tags, completion metrics and dashboard command hashes. Jobs with the same deadline can be reserved in any order. Immediate jobs must remain FIFO.

CPU and jobs/s include enqueue and drain. Peak means the larger incremental PHP heap peak across these two phases. It excludes dashboard reads and process RSS. Queued and retained bytes use Redis `MEMORY USAGE` for keys after enqueue and drain, respectively, less the initial monitoring and marker keys. The byte totals include one full Horizon read per job. They exclude replication, TLS and network headers. Measurements on shared hardware with synthetic handlers cannot establish production latency or cross-zone savings.

## Reproduce

Rebuild the CSV offline from the package root with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/delayed-push.py results/delayed-push.jsonl "$work/replay.csv"
cmp results/delayed-push.csv "$work/replay.csv"
```

For a fresh comparison, use the [Testbench checkout](../TESTING.md#prepare-the-test-app) and the matching Git history. Run a disposable Redis on loopback port 16386 with a private Unix socket. Set `stock` to the checkout and `jobs_socket` to that socket. **The benchmark clears database 0 and all cached scripts on this server.**

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 dea1bb6; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/delayed-push.py "$work/raw.jsonl" "$work/live.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/dea1bb6" --run-id "$id"
```
