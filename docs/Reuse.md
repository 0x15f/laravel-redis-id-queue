# Reusing pending Horizon payloads

Enable `ID_QUEUE_REUSE_PENDING=true` when transfer costs justify extra processing on a shared standalone Redis database. For an eligible dispatch, Redis checks the stored Horizon payload and copies it into queue storage. The queue owns its copy even if the dashboard record expires. The default setting leaves reuse off.

With reuse enabled, **all 64 paired runs transferred fewer bytes**. The median reduction was 44.8% during enqueue and 20.8% across enqueue, worker drain and a dashboard read. Encrypted 64 KiB catalog jobs saved 14,527 protocol bytes per job on both clients. The measured benefit is less network traffic. The queue and Horizon still store separate copies.

## What it cost

Across all 64 pairs, median throughput fell 4.4%. PHP CPU per job rose 3.7% and Redis CPU rose 6.9% during queue processing. Combined CPU including a dashboard read rose 4.0%. Incremental PHP peak memory was unchanged in 56 pairs and rose by about 0.5% in the other eight.

Throughput fell in 42 pairs and rose in 22. Individual changes ranged from −24.1% to +38.1%. That variation makes timing estimates less reliable than byte counts. When sizing workers, use these adjacent comparisons in preference to comparisons across separate runs of the [release benchmark](Performance.md).

## Results by workload

The traffic column shows median bytes per job with reuse off → on. Percentages are the median of four paired changes per row. For example, the encrypted 64 KiB catalog job used **23.7% less total traffic** and **48.5% fewer enqueue bytes**. CPU columns measure time per job. The summary above gives equal weight to each batch pair.

| Client | Job | Input | Traffic B/job | Enqueue bytes | Jobs/s | PHP CPU | Redis CPU | Full CPU |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog | 256 B | 6,831 → 5,937 (-13.1%) | -33.2% | -1.9% | +4.8% | -1.8% | +2.5% |
| PhpRedis | Catalog encrypted | 256 B | 8,595 → 7,259 (-15.5%) | -37.3% | -1.5% | -0.2% | 0.0% | +2.3% |
| PhpRedis | Catalog | 4 KiB | 7,985 → 6,804 (-14.8%) | -36.1% | -10.2% | +10.9% | +12.1% | +9.6% |
| PhpRedis | Catalog encrypted | 4 KiB | 13,214 → 10,724 (-18.9%) | -42.3% | +5.1% | -4.8% | -4.7% | -4.1% |
| PhpRedis | Catalog | 64 KiB | 35,372 → 27,343 (-22.7%) | -47.3% | -8.0% | +7.5% | +10.0% | +3.0% |
| PhpRedis | Catalog encrypted | 64 KiB | 61,363 → 46,836 (-23.7%) | -48.5% | -5.7% | +4.9% | +13.2% | +4.6% |
| PhpRedis | Mixed | 64 KiB | 129,090 → 97,633 (-24.4%) | -49.3% | -7.8% | +7.2% | +16.5% | +9.0% |
| PhpRedis | Mixed encrypted | 64 KiB | 227,777 → 171,647 (-24.6%) | -49.6% | -4.0% | +2.2% | +11.2% | +1.5% |
| Predis | Catalog | 256 B | 6,831 → 5,937 (-13.1%) | -33.2% | -12.5% | +13.6% | +12.5% | +14.1% |
| Predis | Catalog encrypted | 256 B | 8,594 → 7,258 (-15.5%) | -37.3% | -2.7% | +3.7% | +2.9% | +2.6% |
| Predis | Catalog | 4 KiB | 7,985 → 6,803 (-14.8%) | -36.1% | -6.3% | +6.9% | +7.2% | +7.9% |
| Predis | Catalog encrypted | 4 KiB | 13,215 → 10,724 (-18.9%) | -42.3% | -3.0% | +1.8% | +4.4% | +2.0% |
| Predis | Catalog | 64 KiB | 35,371 → 27,343 (-22.7%) | -47.3% | +1.4% | -0.9% | -1.7% | -2.3% |
| Predis | Catalog encrypted | 64 KiB | 61,363 → 46,836 (-23.7%) | -48.5% | +14.6% | -12.4% | -12.1% | -12.4% |
| Predis | Mixed | 64 KiB | 129,090 → 97,633 (-24.4%) | -49.3% | -11.7% | +11.3% | +17.3% | +10.4% |
| Predis | Mixed encrypted | 64 KiB | 227,777 → 171,647 (-24.6%) | -49.6% | -8.8% | +8.4% | +15.8% | +9.8% |

## Method

Both settings used the same [queue and Horizon benchmark](Performance.md#what-the-measurements-cover), including verified encrypted jobs, compact history, Zstd level 3 and no monitored tags. The benchmark ran each case four times per setting, with 150 jobs per batch. It alternated the order of each adjacent pair, starting with reuse off, for **64 matched pairs and 19,200 measured jobs**. The complete run took 92 seconds including setup, warm-up, verification and reporting. PHP and standalone Redis shared logical CPU 2 on the same Linux host. Each batch used a fresh PHP process, a verified disposable Redis instance, an untimed verification pass and five warm-up jobs. Both modes used the same queue and Horizon Redis connection name with distinct prefixes.

- **Traffic** includes enqueue, worker drain and one full dashboard read per job. Enqueue bytes isolate the producer phase. Measurements count Redis protocol bytes in both directions and exclude TLS, TCP, replication and persistence.
- **Jobs/s** divides jobs completed by enqueue and drain time. PHP and Redis CPU measure those two phases per job. Full CPU adds both processes’ dashboard read costs.
- **Changes** use the median of the four paired percentages in each case. The script computes the change for each pair as (on ÷ off − 1) × 100.

The [raw batches](../results/direct-reuse.jsonl) include source fingerprints and phase counters. The [CSV](../results/direct-reuse.csv) gives absolute medians, paired changes and their ranges. The experiment measures a local Redis connection. For production sizing, repeat with representative payloads and monitor Redis latency and CPU as well as transfer volume.

## Reproduce

Use the [locked test application](../TESTING.md#prepare-the-test-app), Docker, GNU patch, Python 3.10+ and Linux taskset. Set `stock` to the absolute path of the Horizon checkout. Use a disposable host with logical CPU 2 available or substitute an available CPU. Reserve loopback port 16385 and run from the repository root.

```sh
set -eu
work=$(mktemp -d)
python3 benchmarks/reuse.py "$work/jobs.jsonl" "$work/jobs.csv" --horizon "$stock" --cpu 2
```

Rebuild the supplied CSV offline with Python alone.

```sh
work=$(mktemp -d)
python3 benchmarks/reuse.py results/direct-reuse.jsonl "$work/direct-reuse.csv"
cmp results/direct-reuse.csv "$work/direct-reuse.csv"
```
