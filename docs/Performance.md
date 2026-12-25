# Queue and Horizon performance at 5587050

These measurements describe the first two optimization passes. See the [current comparison](Dispatch.md) for the latest build and direct comparison with this revision.

The default settings lowered incremental PHP peak memory in all 64 matched batch pairs. Across 16 combinations of payload, encryption and client, the median reduction ranged from **1.1% to 33.7%**. On both clients, 64 KiB encrypted catalog jobs used 31.5% less PHP peak memory. Unencrypted 4 KiB jobs used 10.3% less on PhpRedis and 8.5% less on Predis.

Median throughput rose 5.8% to 33.6% in 15 of 16 cases. The exception was the smallest unencrypted job on PhpRedis, where throughput fell 3.7% and combined CPU rose 4.2%. The median of the 16 per-case changes was +19.8% for jobs/s, −17.9% for PHP CPU and −10.2% for Redis CPU during enqueue and drain. Including a full Horizon read, combined CPU fell 12.8% by that measure. These figures give equal weight to each case. A production workload with different proportions can give different results.

Predis saved about 8,488 protocol bytes per job, or 3.6% to 55.4%, primarily by reusing cached Lua scripts. PhpRedis already used script digests and saved about 396 bytes per job, or 0.2% to 5.5%.

For the separate comparison with stock Laravel Horizon, see the [original workload matrix](../BENCHMARK.md) and [encrypted jobs](EncryptedBenchmarks.md). See the [polling measurements](Polling.md) for idle and delayed jobs and the [validation report](Validation.md) for compatibility and recovery checks.

## When to reuse pending payloads

With `ID_QUEUE_REUSE_PENDING=true`, standalone Redis can copy an eligible job body from the pending Horizon record into queue storage. This keeps separate queue and dashboard copies while avoiding the second transfer from the producer. The comparison used the same named Redis connection for both stores. All cases saw lower enqueue traffic.

Relative to the candidate default, reuse cut enqueue traffic by **33.2% to 49.6%** and total protocol traffic by **13.1% to 24.6%**. On both clients, encrypted 64 KiB catalog jobs fell from 61,363 to 46,836 bytes per job, including the dashboard read. Incremental PHP peak memory was nearly unchanged.

The [direct comparison](Reuse.md) alternated the settings for another 19,200 jobs. All 64 pairs saved traffic. Across the pairs, median throughput fell 4.4% and Redis CPU rose 6.9% with reuse enabled. We recommend using this direct comparison to estimate the cost of enabling the setting.

In the original matrix, the two settings ran at different times. The median of the 16 changes in throughput was −13.2% with reuse, but the unchanged v0.3.0 control also slowed by 11.1%. To check sensitivity to host load, divide each candidate measurement by its own v0.3.0 result, then compare the two ratios for that case. Across cases, the median change after this adjustment was −1.4% in throughput, +0.5% in PHP CPU, +4.7% in Redis CPU and +2.7% in combined CPU including reads. These estimates are sensitive to scheduling. The traffic measurements were steadier.

Reuse is disabled by default. If cross-zone traffic is expensive, test it with your job mix and check Redis CPU headroom. See the [operating requirements](../OPERATIONS.md#reuse-a-pending-horizon-payload) and the [per-case comparison](#reusing-the-pending-horizon-payload) for the direct measurements.

## Where results varied

- The default configuration completed more jobs per second in 56 of 64 matched batch pairs. Timing ranges overlap in several cases. Repeat the test with your CPU scheduling, job handlers and network before resizing workers.
- Dashboard read CPU rose 19.6% for unencrypted 256-byte PhpRedis jobs. The separate read includes expanding all stored payloads and parsing the returned JSON.
- Redis server memory readings varied. For unencrypted 256-byte jobs on PhpRedis the measured retained memory rose 14.2%. See [Redis memory by key](#redis-memory-by-key) for an isolated measurement of the stored records.

### How far can traffic fall?

A 99.99% cut to roughly 7,227 bytes per small PhpRedis job would leave less than one byte for the entire exchange. Individual push, reserve and acknowledgement requests alone exceed that budget. For the [64 KiB encrypted binary workload](Coverage.md), the same goal would leave 47 bytes of the original 473,928 bytes of traffic. A lossless queue cannot carry arbitrary independent 65,536-byte inputs within that budget. Savings depend on input redundancy, the number of transfers and which parts of the workflow share a Redis server.

## What the measurements cover

Both variants ran the ID queue and compact Horizon storage on Laravel 13.48.0 and Horizon 5.52.0. The baseline was [v0.3.0](https://github.com/0x15f/laravel-redis-id-queue/tree/v0.3.0). The environment used PHP 8.4.29, PhpRedis 6.3.0, Predis 3.8.2 and an isolated Redis 8.12.2 server on loopback for each run. Both PHP and Redis ran on logical CPU 2 of a shared host to reduce migration between CPUs. These timings reflect same-core loopback scheduling. They can vary with host contention and do not predict performance across availability zones. The queue used Zstd level 3 with a 1,024-byte threshold and encrypted compression enabled. No tags were monitored. Mirroring and completion receipts were off.

Each job carried a synthetic [catalog field](../benchmarks/Fixtures.php) or a field alternating catalog text and pseudorandom Base64 in 128-byte blocks. Input size refers to that field before serialization and encryption. Both job classes implement `ShouldQueue`. The encrypted class also implements `ShouldBeEncrypted`. The two 256-byte cases stayed below the compression threshold. All larger inputs compressed.

Each case ran four 150-job batches per version and Redis client, alternating which version ran first. The default and opt-in comparisons each covered 19,200 measured jobs, for 38,400 total. Wall time including setup, verification and summaries was 187 seconds. The default took 43 seconds on PhpRedis and 45 on Predis. Reuse took 47 and 52 seconds respectively. A fresh PHP process checked the loaded source paths and cleared the disposable Redis script cache before each batch. An untimed enqueue verified codec choice, matching queue and Horizon bodies, and command contents. Five warm-up jobs ran before timing. Each worker checked job order and payload hashes. After the batch, the runner checked completed records, empty queues, quarantine and timers. An extra untimed dashboard read verified every serialized command, decrypting where applicable.

The first two tables show medians in **v0.3.0 → candidate default** order. The optional reuse table compares candidate settings. Raw rows record the requested `reuse_pending` mode. The v0.3.0 baseline ignores this setting.

| Client | Default | Reuse enabled |
| --- | --- | --- |
| PhpRedis | [CSV](../results/performance-phpredis.csv) · [Raw](../results/performance-phpredis.jsonl) | [CSV](../results/performance-reuse-phpredis.csv) · [Raw](../results/performance-reuse-phpredis.jsonl) |
| Predis | [CSV](../results/performance-predis.csv) · [Raw](../results/performance-predis.jsonl) | [CSV](../results/performance-reuse-predis.csv) · [Raw](../results/performance-reuse-predis.jsonl) |

- **Jobs/s** divides completed jobs by sequential enqueue and worker drain time. PHP and Redis CPU cover the same phases. Redis CPU includes server background work.
- **Traffic** includes enqueue, drain and a full dashboard read in pages of 25. It counts Redis protocol bytes in both directions after subtracting the meter's own requests and replies. TCP, TLS, persistence and replica traffic are excluded.
- **PHP peak** is the larger of the incremental enqueue and drain peaks measured by PHP's allocator, per batch. Fixtures are prepared before timing. Process RSS and extension allocations can differ.
- **Queued** and **retained** memory are per-job changes in Redis used memory after enqueue and drain respectively, including Horizon data. Redis allocator rounding and client buffers can affect small differences.
- **Read** is PHP CPU per dashboard record. **Read peak** is incremental PHP memory during the full read. These measures include JSON parsing and status checks. The command hash comparison runs outside the timed read.

### Queue processing

| Client | Job | Input | Jobs/s (range) | PHP µs/job | Redis µs/job | Traffic B/job |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog | 256 B | 1,932 (1,718–2,101) → 1,860 (1,366–2,133) | 340 → 341 | 179 → 198 | 7,227 → 6,831 |
| PhpRedis | Catalog encrypted | 256 B | 1,521 (1,469–1,556) → 1,964 (1,719–2,248) | 438 → 332 | 221 → 180 | 8,990 → 8,595 |
| PhpRedis | Catalog | 4 KiB | 1,440 (1,303–1,830) → 1,581 (1,541–1,684) | 472 → 421 | 224 → 213 | 8,382 → 7,986 |
| PhpRedis | Catalog encrypted | 4 KiB | 1,197 (1,035–1,248) → 1,277 (1,145–1,483) | 613 → 561 | 225 → 224 | 13,610 → 13,214 |
| PhpRedis | Catalog | 64 KiB | 733 (646–978) → 894 (758–1,098) | 1,072 → 864 | 295 → 269 | 35,769 → 35,372 |
| PhpRedis | Catalog encrypted | 64 KiB | 312 (310–328) → 379 (365–472) | 2,798 → 2,287 | 409 → 355 | 61,759 → 61,363 |
| PhpRedis | Mixed | 64 KiB | 531 (480–543) → 689 (621–731) | 1,468 → 1,091 | 421 → 366 | 129,486 → 129,090 |
| PhpRedis | Mixed encrypted | 64 KiB | 260 (245–275) → 310 (301–314) | 3,215 → 2,640 | 622 → 572 | 228,173 → 227,777 |
| Predis | Catalog | 256 B | 1,563 (1,409–1,571) → 1,654 (1,233–1,925) | 422 → 400 | 222 → 208 | 15,319 → 6,831 |
| Predis | Catalog encrypted | 256 B | 1,279 (1,049–1,615) → 1,424 (1,340–1,815) | 532 → 473 | 272 → 231 | 17,083 → 8,595 |
| Predis | Catalog | 4 KiB | 1,267 (1,058–1,380) → 1,378 (1,318–1,663) | 536 → 498 | 254 → 229 | 16,474 → 7,986 |
| Predis | Catalog encrypted | 4 KiB | 925 (812–1,093) → 1,151 (1,107–1,170) | 779 → 633 | 303 → 239 | 21,702 → 13,214 |
| Predis | Catalog | 64 KiB | 634 (607–708) → 763 (699–879) | 1,217 → 1,000 | 349 → 313 | 43,859 → 35,372 |
| Predis | Catalog encrypted | 64 KiB | 300 (284–375) → 401 (320–438) | 2,893 → 2,147 | 438 → 351 | 69,851 → 61,363 |
| Predis | Mixed | 64 KiB | 492 (421–548) → 655 (583–705) | 1,579 → 1,144 | 457 → 384 | 137,578 → 129,090 |
| Predis | Mixed encrypted | 64 KiB | 255 (236–267) → 293 (276–307) | 3,290 → 2,824 | 645 → 589 | 236,265 → 227,777 |

### Memory and dashboard reads

| Client | Job | Input | PHP peak KiB | Queued KiB/job | Retained KiB/job | Read µs/job | Read peak KiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog | 256 B | 33.2 → 32.8 | 3.10 → 3.15 | 1.76 → 2.01 | 8.9 → 10.6 | 86.3 → 79.6 |
| PhpRedis | Catalog encrypted | 256 B | 34.8 → 34.4 | 4.27 → 4.17 | 2.27 → 2.50 | 13.0 → 10.8 | 92.5 → 88.4 |
| PhpRedis | Catalog | 4 KiB | 62.9 → 56.4 | 4.17 → 4.07 | 2.29 → 2.21 | 41.5 → 41.1 | 260.3 → 259.5 |
| PhpRedis | Catalog encrypted | 4 KiB | 83.8 → 65.3 | 6.95 → 7.03 | 3.74 → 3.75 | 68.8 → 77.1 | 271.0 → 266.1 |
| PhpRedis | Catalog | 64 KiB | 378.9 → 304.4 | 17.89 → 17.90 | 9.25 → 9.23 | 361.2 → 324.1 | 2,076.9 → 2,076.9 |
| PhpRedis | Catalog encrypted | 64 KiB | 731.8 → 501.3 | 33.16 → 33.27 | 16.92 → 16.93 | 842.1 → 765.5 | 3,237.8 → 3,213.1 |
| PhpRedis | Mixed | 64 KiB | 370.9 → 302.7 | 65.46 → 65.27 | 32.84 → 33.00 | 443.9 → 380.5 | 1,977.3 → 1,976.9 |
| PhpRedis | Mixed encrypted | 64 KiB | 756.5 → 501.3 | 113.31 → 113.11 | 56.37 → 56.39 | 960.4 → 1,016.9 | 3,381.8 → 3,293.1 |
| Predis | Catalog | 256 B | 34.4 → 33.6 | 3.12 → 3.16 | 1.75 → 1.74 | 22.0 → 26.1 | 81.9 → 76.0 |
| Predis | Catalog encrypted | 256 B | 36.8 → 35.7 | 4.26 → 4.18 | 2.25 → 2.26 | 29.8 → 26.8 | 89.1 → 88.4 |
| Predis | Catalog | 4 KiB | 62.9 → 57.5 | 4.18 → 4.09 | 2.19 → 2.16 | 45.1 → 39.8 | 260.3 → 259.5 |
| Predis | Catalog encrypted | 4 KiB | 83.8 → 65.3 | 7.01 → 7.02 | 3.67 → 3.75 | 90.0 → 96.2 | 271.0 → 266.1 |
| Predis | Catalog | 64 KiB | 378.9 → 304.4 | 17.94 → 17.85 | 9.28 → 9.21 | 302.0 → 295.3 | 2,076.9 → 2,076.9 |
| Predis | Catalog encrypted | 64 KiB | 731.8 → 501.3 | 33.18 → 33.33 | 16.94 → 16.95 | 883.9 → 897.3 | 3,237.8 → 3,213.1 |
| Predis | Mixed | 64 KiB | 370.9 → 336.8 | 65.49 → 65.33 | 32.85 → 33.00 | 447.7 → 434.2 | 1,977.3 → 1,976.9 |
| Predis | Mixed encrypted | 64 KiB | 756.5 → 544.8 | 113.37 → 113.11 | 56.41 → 56.37 | 968.3 → 1,018.0 | 3,381.8 → 3,293.1 |

### Reusing the pending Horizon payload

Each row shows the candidate with reuse enabled. Values in parentheses show the change from the **candidate default** on the same client and payload. Traffic includes the dashboard read. The two modes ran separately, each paired with v0.3.0. Timing differences between modes also reflect changes in host load. The CSVs report changes against their own v0.3.0 baseline.

| Client | Job | Input | Traffic B/job | Jobs/s | PHP µs/job | Redis µs/job | PHP peak KiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog | 256 B | 5,937 (-13.1%) | 1,683 (-9.5%) | 374 (+9.7%) | 224 (+12.8%) | 32.9 (+0.5%) |
| PhpRedis | Catalog encrypted | 256 B | 7,259 (-15.5%) | 1,473 (-25.0%) | 434 (+30.9%) | 249 (+38.1%) | 34.6 (+0.5%) |
| PhpRedis | Catalog | 4 KiB | 6,803 (-14.8%) | 1,480 (-6.4%) | 447 (+6.3%) | 231 (+8.1%) | 56.4 (0.0%) |
| PhpRedis | Catalog encrypted | 4 KiB | 10,724 (-18.8%) | 1,111 (-13.0%) | 639 (+13.8%) | 265 (+18.1%) | 65.3 (0.0%) |
| PhpRedis | Catalog | 64 KiB | 27,343 (-22.7%) | 838 (-6.2%) | 919 (+6.4%) | 290 (+8.0%) | 304.4 (0.0%) |
| PhpRedis | Catalog encrypted | 64 KiB | 46,836 (-23.7%) | 350 (-7.7%) | 2,441 (+6.8%) | 419 (+18.1%) | 501.3 (0.0%) |
| PhpRedis | Mixed | 64 KiB | 97,633 (-24.4%) | 588 (-14.6%) | 1,243 (+13.9%) | 459 (+25.4%) | 302.7 (0.0%) |
| PhpRedis | Mixed encrypted | 64 KiB | 171,647 (-24.6%) | 279 (-10.2%) | 2,906 (+10.1%) | 687 (+20.0%) | 501.3 (0.0%) |
| Predis | Catalog | 256 B | 5,937 (-13.1%) | 1,393 (-15.8%) | 476 (+18.8%) | 244 (+17.4%) | 33.6 (0.0%) |
| Predis | Catalog encrypted | 256 B | 7,259 (-15.5%) | 1,235 (-13.3%) | 552 (+16.8%) | 270 (+16.7%) | 35.7 (0.0%) |
| Predis | Catalog | 4 KiB | 6,803 (-14.8%) | 1,269 (-7.9%) | 540 (+8.3%) | 251 (+9.6%) | 57.5 (0.0%) |
| Predis | Catalog encrypted | 4 KiB | 10,724 (-18.8%) | 958 (-16.8%) | 747 (+18.0%) | 295 (+23.4%) | 65.3 (0.0%) |
| Predis | Catalog | 64 KiB | 27,343 (-22.7%) | 749 (-1.9%) | 1,019 (+1.9%) | 318 (+1.8%) | 304.4 (0.0%) |
| Predis | Catalog encrypted | 64 KiB | 46,836 (-23.7%) | 315 (-21.5%) | 2,688 (+25.2%) | 495 (+41.0%) | 501.3 (0.0%) |
| Predis | Mixed | 64 KiB | 97,633 (-24.4%) | 492 (-24.9%) | 1,487 (+30.0%) | 555 (+44.6%) | 336.8 (0.0%) |
| Predis | Mixed encrypted | 64 KiB | 171,647 (-24.6%) | 245 (-16.5%) | 3,287 (+16.4%) | 777 (+31.9%) | 544.8 (0.0%) |

## Source snapshots

The runner hashes PHP files in the source and configuration directories before starting either variant. The recorded SHA-256 fingerprints let you verify which code ran.

| Variant | Fingerprint |
| --- | --- |
| candidate | `2e2a61cae910736bd2c2dd09076b5176d849c572aa0e470bf91c1849382dbed3` |
| v0.3.0 | `97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989` |

## Reproduce

Use a disposable Linux host with Docker, Git, Python 3.10+, GNU patch and the [locked Horizon test app](../TESTING.md#prepare-the-test-app). The commands expect `stock` to point to the absolute path of the Horizon checkout. The run uses Linux taskset and Docker CPU affinity. Replace 2 with an available CPU number on your host. Reserve loopback port 16385 and keep other CPU-intensive processes stopped. Run from the package root.

```sh
set -eu
work=$(mktemp -d)
git clone --branch v0.3.0 --depth 1 \
  https://github.com/0x15f/laravel-redis-id-queue.git "$work/baseline"
run_queue_comparison() (
    mode=$1
    shift
    for client in phpredis predis; do
        stem="$work/$mode-$client"
        python3 benchmarks/performance.py run "$stock" "$work/baseline" \
            "$stem.jsonl" --cpu 2 --client "$client" "$@"
        python3 benchmarks/performance.py summarize "$stem.jsonl" "$stem.csv"
    done
)
run_queue_comparison default
run_queue_comparison reuse --reuse-pending
python3 benchmarks/performance.py fingerprint .
echo "$work"
```

### Small-job timing check

Repeating the 256-byte PhpRedis comparison with 16 alternating pairs per case yielded **+30.3% throughput** for plain jobs and **+19.5%** for encrypted jobs. The plain job result changed direction from the first four pairs. For plain jobs the longer run measured 23.8% less PHP CPU and 19.7% less Redis CPU, with a 5.5% reduction in traffic. The variation in timing limits confidence in the size of any speedup. The original matrix above is unchanged. See the [summary](../results/small.csv) and [9,600-job run](../results/small.jsonl).

Run after the comparison above on logical CPU 2 with port 16385 available.

```sh
python3 benchmarks/small.py "$stock" "$work/baseline" "$work/small.jsonl"
```

### Redis memory by key

A separate check measured 150 plain 256-byte catalog jobs in six alternating batches per version and client. The median footprint of queued keys fell by about 30 bytes per job. For this fixture, shorter IDs save ten bytes per entry in each of the ready list, attempts hash and bodies hash. Completed Horizon records retain the original Laravel UUID.

| Client and raw samples | Queued bytes per job | Retained bytes per job |
| --- | ---: | ---: |
| [PhpRedis](../results/memory-phpredis.jsonl) | 3,142.27 → 3,112.21 | 2,001.33 → 2,001.29 |
| [Predis](../results/memory-predis.jsonl) | 3,142.25 → 3,112.28 | 2,001.30 → 2,001.36 |

The test sums Redis `MEMORY USAGE` with `SAMPLES 0` across all keys in an isolated disposable database at each stage. This separates key memory from server-wide changes such as client buffers and allocator overhead. Measure server-wide memory too when sizing a production instance.

The raw samples include stage, key totals, total key bytes, server used memory, client memory and script memory. To rerun on loopback port 16386, use the same baseline and Horizon checkout as above.

```sh
for client in phpredis predis; do
    python3 benchmarks/memory.py "$stock" "$work/baseline" "$work/memory-$client.jsonl" "$client"
done
```

### Offline verification

To rebuild the four main CSVs without Docker or Redis, use a new output directory.

```sh
work=$(mktemp -d)
for source in results/performance-*.jsonl; do
    name=$(basename "$source" .jsonl)
    python3 benchmarks/performance.py summarize "$source" "$work/$name.csv"
    cmp "results/$name.csv" "$work/$name.csv"
done
```
