# Redis work per job

Batching helps most when many jobs become ready together. At 100 delayed and 100 expired jobs per call, Redis wrote 52.68 bytes per move to a replica, down from 251.15 bytes. **The 79% reduction applies only to moving IDs back to the ready list.** Dispatch, processing and Horizon history also use bandwidth. A queue that processes only immediate jobs will never see this particular saving.

The previous build is `7f55613`. The release is v0.3.0. Both comparisons use the same input data, Zstd level 3, a 1,024-byte threshold and encrypted compression enabled. Pending reuse, IQ3 writes and deferred event JSON stayed off. No monitored tags were configured.

## Job processing

| Workload | Compared with | Jobs/s | PHP CPU/job | Redis CPU/job | PHP peak | Client traffic/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Immediate, Horizon | v0.3.0 | +18.6% | −17.0% | −10.6% | −19.0% | −5.4% |
| Immediate, Horizon | 7f55613 | +0.8% | +0.4% | −3.0% | unchanged | −0.1% |
| Delayed and retry | v0.3.0 | +12.1% | −10.3% | −7.3% | −10.2% | −12.2% |
| Delayed and retry | 7f55613 | −2.1% | +2.0% | +1.5% | unchanged | −0.2% |

Immediate jobs ran faster than v0.3.0 in all 16 cases, ranging from +6.5% to +34.5%. Against 7f55613, eight ran faster and eight slower. The largest slowdown was 11.0% for a 64 KiB encrypted catalog job on Predis. Dispatch and processing account for the throughput and CPU columns. Including a dashboard read, median combined PHP and Redis CPU per immediate job fell 12.5% versus the release. Client bytes include that read.

PHP peak measures the larger of two increases in allocated heap, one during enqueue and one during processing. It excludes the prebuilt fixture and does not measure process RSS. Immediate jobs showed little change in Redis memory versus the release. The median change was −0.3% per queued job and +0.7% per completed job. For small plain jobs the [threshold experiment](Thresholds.md) found larger Redis memory savings at a cost in PHP CPU. The default stays at 1,024 bytes.

For delayed jobs, improvements in the [isolated Redis operation](MigrationCosts.md) did not translate into a consistent throughput improvement over 7f55613. The largest paired slowdown was 19.9% for the plain 256-byte PhpRedis queue without Horizon, moving one job per call. Treat the timing differences as workload specific. Test on a replica of your deployment before changing worker counts or batch limits. No cross-zone link or provider billing was measured.

## What changed

- A poll with nothing due skips the migration tables. When a queue has a body and no mirror, the attempt increment checks the hash type before any reservation write.
- Each source moves up to 100 IDs per Redis command inside the same atomic script. A sorted prefix can be removed by rank because the selection starts at the lowest score and other clients cannot interleave. If the range command is denied, the script falls back to removing the selected IDs. A single move uses the original commands. The configured migration limit and the expanded body budget still apply separately to each source.
- Horizon reads the stored ID with the status fields. Successful completions send fewer arguments. A missing ID or payload still triggers restoration, and failures retain exception details.

There are no new configuration requirements or changes to stored jobs and history in this patch. Existing [IQ3 reader requirements](Encryption.md#deploy-readers-first) still apply. The [batch tests](../tests/batches.php) exercise order at score ties, missing bodies, wakeups, stale acknowledgments and future leases on standalone Redis and Redis Cluster. [Dashboard tests](../tests/history.php) cover partial records. [Permission tests](../tests/tag-permissions.php) exercise the fallback. A failed primary can still lose writes that have not reached a replica. Handlers still need to tolerate redelivery.

## Samples and calculations

The immediate runs covered plain and encrypted fields of 256 B, 4 KiB and 64 KiB, plus mixed 64 KiB fields. Each client ran 8 cases × 3 builds × 6 orders × 150 jobs. See the [PhpRedis CSV](../results/redis-phpredis.csv), [raw samples](../results/redis-phpredis.jsonl), [Predis CSV](../results/redis-predis.csv) and [raw samples](../results/redis-predis.jsonl).

The [delayed and retry CSV](../results/redis-due.csv) and [raw samples](../results/redis-due.jsonl) cover two clients × 11 cases × 3 builds × 6 orders × 100 jobs. Each client tested plain and encrypted 256-byte fields, with and without Horizon, at limits of 1 and 100. Horizon also ran a release and retry, a 4 KiB plain catalog and a 64 KiB encrypted mixed batch.

For immediate jobs the table takes a median across case changes calculated from each build's median measurement. For delayed jobs it takes the median across cases of the six paired percentage changes per case. For comparison, using ratios of absolute medians for delayed throughput gives +14.1% against v0.3.0 and −3.4% against 7f55613. Each case receives equal weight. All runs used loopback Redis on shared Boat hardware, PHP 8.4.29, Laravel 13.48.0 and Horizon 5.52.0. Only the separate migration experiment attached a replica.

## Reproduce

Use a disposable host and the [locked test app](../TESTING.md#prepare-the-test-app). Set `$stock` to the absolute path of that checkout. Use available logical CPUs. The scripts start disposable Redis containers on loopback ports 16385 and 16419 and flush their databases. Start at the package root.

```bash
set -eu
work=$(mktemp -d)
mkdir "$work/base" "$work/previous"
git archive v0.3.0 src config VERSION | tar -x -C "$work/base"
git archive 7f55613 src config | tar -x -C "$work/previous"
for client in phpredis predis
do
    file="$work/$client"
    python3 benchmarks/performance.py run "$stock" "$work/base" "$file.jsonl" \
        --previous "$work/previous" --client "$client" --cpu 3 --reps 6
    python3 benchmarks/performance.py summarize "$file.jsonl" "$file.csv"
done
cp benchmarks/due.py "$work/"
patch -p0 -d "$work" < benchmarks/redis-due.patch
PYTHONPATH="$PWD/benchmarks" python3 "$work/due.py" "$work/due.jsonl" "$work/due.csv" \
    --horizon "$stock" --baseline "$work/base" --previous "$work/previous" --cpu 1
```

To rebuild just the CSVs from the supplied raw samples, use Python 3.10+ and patch.

```bash
set -eu
work=$(mktemp -d)
for client in phpredis predis
do
    python3 benchmarks/performance.py summarize "results/redis-$client.jsonl" "$work/$client.csv"
    cmp "results/redis-$client.csv" "$work/$client.csv"
done
cp benchmarks/due.py "$work/"
patch -p0 -d "$work" < benchmarks/redis-due.patch
PYTHONPATH="$PWD/benchmarks" python3 "$work/due.py" results/redis-due.jsonl "$work/due.csv"
cmp results/redis-due.csv "$work/due.csv"
```
