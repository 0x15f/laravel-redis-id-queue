# Compact Laravel and Horizon metadata

A plain test job carrying a 256-byte product field needed 999 bytes per stored copy. IQ4 reduced it to 734 bytes without running Zstd below the configured threshold. For the corresponding encrypted job the frame fell from 1,441 to 1,176 bytes with metadata alone and to 904 bytes with encrypted packing as well. These are medians for PhpRedis with no monitored tags. Horizon stores a second copy of the frame.

Use **compact metadata** when many jobs have the standard Laravel layout and Redis traffic matters more than the extra processing on small jobs. Use [encrypted packing](Encryption.md#pack-encrypted-commands) to remove the larger Base64 overhead of encrypted commands. The switches are independent. Both default to off. Neither changes a handler or the JSON Laravel returns to listeners.

## Rollout

1. Upgrade every worker, dashboard, CLI host, scheduler and application that reads or repairs the same queues and history. Leave `ID_QUEUE_COMPACT_METADATA=false` during the upgrade. Run `php artisan id-queue:check redis --queue=orders` with the relevant connection and queue on each deployment. Verify that `readable_frame_versions` includes `4`. This describes only the process that ran the check.
2. Set `'compact_metadata' => true` on a single ID queue connection. For automatic rollout to all selected connections use `ID_QUEUE_COMPACT_METADATA=true`. If the published package config predates this option, add `'compact_metadata' => env('ID_QUEUE_COMPACT_METADATA', false)`. Connection settings override the global default. Rebuild cached config and restart long-running processes.
3. Check queue latency, PHP CPU, application and replica traffic, [quarantine and memory](../OPERATIONS.md#what-to-monitor). If pending frame reuse is enabled, a smaller job can drop below its [512-byte cutoff](../OPERATIONS.md#reuse-a-pending-horizon-payload). That can increase dispatch traffic. The measurements below used reuse off.

**Older workers can quarantine IQ4 jobs.** To roll back, disable compact metadata on all writers, refresh cached configuration and restart them. Keep IQ4 readers until all ready, delayed, reserved and quarantined jobs, mirrors, receipts, retained Horizon history and any backups you plan to restore are readable by the older build or have expired. A flag change never rewrites existing data.

## What fits

The [field tables](../src/Metadata.php) specify the exact key names and order for ordinary Laravel jobs and jobs with Horizon's four appended fields. The writer stores the values in order, including the original UUID, ID, delay, retries, command name, batch ID, tags and timestamps. No value is inferred from another. Both layouts were measured on Laravel 13.48. Another framework release, a payload hook, Laravel log context (`illuminate:log:context`), an extra data field, a retry link or reordered keys can cause a fallback to IQ1, IQ2 or IQ3. PHP arrays with references also use the old path. Existing JSON migration behavior stays in place.

The first 12 bytes retain the version, codec, original expanded size and CRC positions. A byte after the checksum selects the layout and command representation. The CRC covers the prefix, layout byte and serialized values before outer compression. It detects accidental corruption. Continue using trusted Redis storage. The reader restores the original keys before returning data to Laravel. The 32 MiB limit, plain payload compression threshold and Redis migration budget use the original size with field names. An excluded encrypted command stays byte-for-byte intact, even if its metadata is compacted.

## Horizon benchmark

The [43,500-job run](../results/metadata.csv) measured dispatch, worker execution and a full dashboard read per job. **Both** means compact metadata and encrypted packing enabled. All versions used Zstd level 3, a 1 KiB threshold and encrypted compression. Raw Horizon timestamps and notifications were on. Body mirroring, sparse counters, dashboard receipts and deferred events were off.

| Settings and reference | Jobs/s | PHP CPU | Redis CPU | Peak PHP | Client bytes | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Both vs v0.3.0 | +13.72% | −13.01% | −12.62% | −12.68% | −38.73% | −21.95% | −16.43% |
| Both vs v0.3.0, PhpRedis | +13.70% | −14.04% | −10.93% | −16.05% | −25.45% | −21.95% | −16.43% |
| Both vs v0.3.0, Predis | +13.83% | −11.20% | −13.71% | −12.12% | −57.93% | −21.92% | −16.43% |
| Both vs v0.3.0, no monitored tags | +15.02% | −12.10% | −13.62% | −12.68% | −38.73% | −22.29% | −16.43% |
| Both vs v0.3.0, monitored | +11.56% | −13.63% | −9.16% | −17.88% | −45.05% | −14.39% | −11.74% |
| Both vs v0.3.0, encrypted | +13.22% | −10.49% | −13.10% | −23.68% | −44.15% | −28.62% | −23.99% |
| Both vs ef62427 | +0.65% | +0.55% | −0.83% | unchanged | −20.54% | −21.36% | −16.46% |
| IQ4 alone vs ef62427 | +0.17% | +0.36% | −0.44% | unchanged | −7.50% | ≈0% | −0.01% |
| Both vs packing alone, encrypted | −0.48% | +0.65% | −0.24% | unchanged | −10.27% | −1.46% | −1.28% |

Both options beat v0.3.0 on throughput in 16 of 16 cases, by at least 8.08%. The median gain was 86.27 percentage points short of 99.99%. Against the preceding build, `ef62427`, nine cases improved. The slowest relative result was the small plain Predis job, down 6.06% with PHP CPU up 12.5%. For the four small cases, metadata alone reduced traffic by 14.11% but increased PHP CPU by 5.53%. Fewer bytes do not always reduce allocated memory because Redis allocates in size classes.

Compared with `ef62427`, a 64 KiB mixed encrypted field on PhpRedis used 43.1% less client traffic with both options enabled. The plain equivalent saved just 0.5%. Most of the gain on large encrypted jobs comes from packing. For 64 KiB mixed encrypted input the median stored frame went from 56,241 bytes to 55,976 with metadata alone, 31,994 with packing alone and 31,729 with both.

## Replication

The [immediate](../results/metadata-ready.csv) and [delayed](../results/metadata-delayed.csv) runs each verified 7,500 jobs with one live replica, PhpRedis and no monitored tags. The six cases used 256-byte and 64 KiB catalog fields and 64 KiB mixed fields, each plain and encrypted. The replica had to contain every completed ID, final status and matching dashboard frame. The figures below compare with `ef62427`.

| Settings | Immediate client | Immediate replica | Delayed client | Delayed replica |
| --- | ---: | ---: | ---: | ---: |
| IQ4 metadata alone | −1.93% | −1.81% | −1.95% | −1.80% |
| IQ4 with packing for encrypted jobs | −20.69% | −15.09% | −21.88% | −14.72% |

For the 64 KiB mixed encrypted case, the two options together reduced replica traffic by 42.52% on immediate jobs and 42.46% on delayed jobs. The matching plain jobs saved 0.52% in each run.

Application totals include one dashboard read. Replication offsets measure changes to one replica. Only the connections that actually cross availability zones contribute to your cross-zone bill. The workload mix, read frequency and number of replicas matter. These percentages cannot predict savings on a specific 10 TB bill.

## Method and checks

The local fixture used macOS, PHP 8.5.13, Laravel 13.48, Horizon 5.52, Redis 8.2.3 with libc, PhpRedis 6.3 and Predis 3.8.2. All jobs were synthetic. Each of the 16 CPU cases used five rotated orders of five configurations so each configuration occupied every position. Twelve cases had no monitored tags. Four used a monitored tag with a 4 KiB catalog field. Eight were encrypted. Medians are calculated within each case and then across case-level percentage changes with equal weight. They are not byte-weighted aggregates. Small timing differences on a shared host can be noise.

Jobs per second and CPU include dispatch and drain. Peak PHP is the larger incremental heap peak of those phases. Client bytes include the dashboard phase. Redis memory sums key usage with all samples, including Horizon. Retained memory is measured after drain. These figures exclude process overhead, TLS, network headers, production handlers and cross-zone latency. The replication runs use separate Redis client counters and replication offsets.

Both clients passed standalone and three-primary Cluster checks. Tests included old frames, Zstd and LZ4, previous encryption keys, delayed retries, missing decoders, corrupted mirrors, failed-job retry, JSON rollback, dashboard replay and concurrent delivery. Cross-version checks with v0.3.0 used compatible writes with IQ4 and packing disabled. They do not make older workers able to read IQ4.

## Reproduce

From the package root, rebuild and compare all three CSVs offline using Python 3.10 or later.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/metadata.jsonl "$work/jobs.csv" --metadata
cmp results/metadata.csv "$work/jobs.csv"
python3 benchmarks/replication.py results/metadata-ready.jsonl "$work/ready.csv" --metadata --immediate
cmp results/metadata-ready.csv "$work/ready.csv"
python3 benchmarks/replication.py results/metadata-delayed.jsonl "$work/delayed.csv" --metadata
cmp results/metadata-delayed.csv "$work/delayed.csv"
```

For fresh measurements, prepare the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use source fingerprint `75dc23cb8c1e56136b6d2c6e1fb6435d90113c24158b45298f64397374caf7ed`. Run a dedicated loopback Redis on port 16386 with a private Unix socket at `jobs_socket`. The benchmark **clears database 0 and the script cache**.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 ef62427
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
run_id() {
    redis-cli -s "$1" info server | tr -d '\r' | sed -n 's/^run_id://p'
}
python3 benchmarks/counters.py "$work/jobs.jsonl" "$work/jobs.csv" --metadata \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/ef62427" \
    --run-id "$(run_id "$jobs_socket")"
```

Prepare a [disposable replication pair](Replication.md#reproduce) on ports 16436 and 16437. Point `primary_socket` and `replica_socket` at their private Unix sockets. This harness also clears its database and script cache.

```bash
for mode in ready delayed
do
    set --
    if [ "$mode" = ready ]; then set -- --immediate; fi
    python3 benchmarks/replication.py "$work/$mode.jsonl" "$work/$mode.csv" \
        --metadata --horizon "$stock" --release "$work/v0.3.0" --prior "$work/ef62427" \
        --current . --primary-id "$(run_id "$primary_socket")" \
        --replica-id "$(run_id "$replica_socket")" --unpinned "$@"
done
```
