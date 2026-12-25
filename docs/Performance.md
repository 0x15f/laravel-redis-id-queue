# Queue and Horizon performance since v0.3.0

Across 16 combinations of payload, encryption and Redis client, the candidate completed **8.0% to 37.3% more jobs per second** at the median. PHP CPU per job fell 10.7% to 29.6% during enqueue and drain. Including one full dashboard read per job, combined PHP and Redis CPU fell 6.6% to 22.8%. These are changes from the previous ID queue release. For the separate comparison with stock Laravel Horizon, see the [original workload matrix](../BENCHMARK.md) and [encrypted jobs](EncryptedBenchmarks.md).

With 64 KiB encrypted catalog jobs on PhpRedis, throughput rose from 310 to 345 jobs/s. Incremental PHP peak memory fell from 732 to 617 KiB. The encrypted mixed workload saved 18.4% of peak PHP memory on both clients.

Predis benefited most from reusing cached Lua scripts. Protocol traffic dropped by roughly 8,488 bytes per job, saving 55.4% on unencrypted 256-byte catalog jobs and 3.6% on encrypted 64 KiB mixed jobs. PhpRedis already used script digests. It saved about 396 bytes per job, or 0.2% to 5.5%.

See the [polling measurements](Polling.md) for idle and delayed jobs and the [validation report](Validation.md) for compatibility and recovery checks.

## Where results varied

- Throughput improved in 61 of 64 matched batch pairs. Several timing ranges overlap. An earlier unpinned pilot on an intermediate revision showed lower throughput for small encrypted jobs with PhpRedis. Repeat the test using your CPU scheduling and network before resizing workers.
- Unencrypted 4 KiB jobs used 2.4% more peak PHP memory on both clients. An earlier run showed a 3.5% increase, prompting a change to release an extra reference to the payload before Horizon prepares the job.
- Queue processing used less Redis CPU in 15 cases. The exception was encrypted 64 KiB catalog data with PhpRedis, up 8.9%. Dashboard reads also varied. The biggest relative PHP CPU increase was for encrypted 256-byte jobs with PhpRedis, from 11.7 to 14.6 µs per record.
- Redis memory changes were mixed. For unencrypted 256-byte jobs on PhpRedis the measured retained memory grew 12.0%, from 1.65 to 1.85 KiB per job. At 64 KiB, retained memory changed by less than 2% in every case.

## What the measurements cover

Both variants ran the ID queue and compact Horizon storage on Laravel 13.48.0 and Horizon 5.52.0. The baseline was [v0.3.0](https://github.com/0x15f/laravel-redis-id-queue/tree/v0.3.0). The environment used PHP 8.4.29, PhpRedis 6.3.0, Predis 3.8.2 and one isolated Redis 8.12.2 server on loopback. Both PHP and Redis ran on logical CPU 2 of a shared host to reduce migration between CPUs. These timings reflect same-core loopback scheduling. They can vary with host contention and do not predict performance across availability zones. The queue used Zstd level 3 with a 1,024-byte threshold and encrypted compression enabled. No tags were monitored. Mirroring and completion receipts were off.

Each job carried a synthetic [catalog field](../benchmarks/Fixtures.php) or a field alternating catalog text and pseudorandom Base64 in 128-byte blocks. Input size refers to that field before serialization and encryption. Both job classes implement `ShouldQueue`. The encrypted class also implements `ShouldBeEncrypted`. The two 256-byte cases stayed below the compression threshold. All larger inputs compressed.

Each case ran four 150-job batches per version and Redis client, alternating which version ran first. That gives 19,200 measured jobs. A fresh PHP process checked the loaded source paths and cleared the disposable Redis script cache before each batch. An untimed enqueue verified codec choice, matching queue and Horizon bodies, and command contents. Five warm-up jobs ran before timing. Each worker checked job order and payload hashes. After the batch, the runner checked completed records, empty queues, quarantine and timers. An extra untimed dashboard read verified every serialized command, decrypting where applicable.

Tables show medians in **v0.3.0 → candidate** order. The [PhpRedis CSV](../results/performance-phpredis.csv) and [Predis CSV](../results/performance-predis.csv) include percentage changes and ranges for key metrics. Raw [PhpRedis](../results/performance-phpredis.jsonl) and [Predis](../results/performance-predis.jsonl) batches retain the phase counters.

- **Jobs/s** divides completed jobs by sequential enqueue and worker drain time. PHP and Redis CPU cover the same phases. Redis CPU includes server background work.
- **Traffic** includes enqueue, drain and a full dashboard read in pages of 25. It counts Redis protocol bytes in both directions after subtracting the meter's own requests and replies. TCP, TLS, persistence and replica traffic are excluded.
- **PHP peak** is the larger of the incremental enqueue and drain peaks measured by PHP's allocator, per batch. Fixtures are prepared before timing. Process RSS and extension allocations can differ.
- **Queued** and **retained** memory are per-job changes in Redis used memory after enqueue and drain respectively, including Horizon data. Redis allocator rounding and client buffers can affect small differences.
- **Read** is PHP CPU per dashboard record. **Read peak** is incremental PHP memory during the full read. These measures include JSON parsing and status checks. The command hash comparison runs outside the timed read.

### Queue processing

| Client | Job | Input | Jobs/s (range) | PHP µs/job | Redis µs/job | Traffic B/job |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog | 256 B | 1,461 (1,403–1,574) → 1,679 (1,593–2,232) | 443 → 376 | 241 → 222 | 7,227 → 6,831 |
| PhpRedis | Catalog encrypted | 256 B | 1,436 (1,111–1,614) → 1,550 (1,511–1,579) | 463 → 412 | 235 → 233 | 8,991 → 8,594 |
| PhpRedis | Catalog | 4 KiB | 1,285 (1,111–1,430) → 1,483 (1,428–1,971) | 534 → 442 | 249 → 234 | 8,382 → 7,983 |
| PhpRedis | Catalog encrypted | 4 KiB | 995 (792–1,065) → 1,110 (915–1,200) | 732 → 636 | 277 → 268 | 13,610 → 13,214 |
| PhpRedis | Catalog | 64 KiB | 667 (574–729) → 861 (726–1,124) | 1,179 → 879 | 323 → 288 | 35,767 → 35,371 |
| PhpRedis | Catalog encrypted | 64 KiB | 310 (298–338) → 345 (329–415) | 2,804 → 2,454 | 410 → 446 | 61,759 → 61,363 |
| PhpRedis | Mixed | 64 KiB | 469 (447–506) → 644 (557–721) | 1,651 → 1,162 | 477 → 405 | 129,486 → 129,090 |
| PhpRedis | Mixed encrypted | 64 KiB | 239 (225–274) → 294 (251–335) | 3,508 → 2,818 | 674 → 621 | 228,174 → 227,778 |
| Predis | Catalog | 256 B | 1,228 (1,204–1,327) → 1,447 (1,303–1,477) | 529 → 454 | 286 → 239 | 15,319 → 6,831 |
| Predis | Catalog encrypted | 256 B | 1,181 (926–1,199) → 1,351 (1,297–1,532) | 562 → 491 | 289 → 244 | 17,083 → 8,595 |
| Predis | Catalog | 4 KiB | 1,239 (1,063–1,365) → 1,385 (1,307–1,500) | 550 → 491 | 261 → 233 | 16,473 → 7,985 |
| Predis | Catalog encrypted | 4 KiB | 890 (769–1,045) → 1,037 (966–1,181) | 811 → 695 | 317 → 272 | 21,702 → 13,214 |
| Predis | Catalog | 64 KiB | 642 (603–702) → 805 (685–882) | 1,210 → 952 | 337 → 299 | 43,859 → 35,372 |
| Predis | Catalog encrypted | 64 KiB | 287 (269–322) → 332 (322–360) | 3,025 → 2,582 | 466 → 439 | 69,851 → 61,363 |
| Predis | Mixed | 64 KiB | 418 (402–488) → 548 (525–573) | 1,847 → 1,373 | 545 → 458 | 137,578 → 129,091 |
| Predis | Mixed encrypted | 64 KiB | 219 (204–239) → 257 (256–281) | 3,791 → 3,198 | 783 → 691 | 236,265 → 227,777 |

### Memory and dashboard reads

| Client | Job | Input | PHP peak KiB | Queued KiB/job | Retained KiB/job | Read µs/job | Read peak KiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog | 256 B | 33.2 → 32.8 | 3.09 → 3.13 | 1.65 → 1.85 | 12.6 → 9.8 | 86.3 → 80.2 |
| PhpRedis | Catalog encrypted | 256 B | 34.8 → 34.4 | 4.26 → 4.15 | 2.20 → 2.24 | 11.7 → 14.6 | 92.5 → 89.1 |
| PhpRedis | Catalog | 4 KiB | 62.9 → 64.4 | 4.03 → 4.04 | 2.20 → 2.18 | 38.3 → 34.6 | 260.3 → 260.2 |
| PhpRedis | Catalog encrypted | 4 KiB | 83.8 → 73.3 | 7.02 → 7.02 | 3.79 → 3.68 | 84.1 → 81.2 | 271.0 → 266.8 |
| PhpRedis | Catalog | 64 KiB | 378.9 → 380.4 | 17.84 → 17.89 | 9.30 → 9.15 | 364.3 → 359.2 | 2,076.9 → 2,076.9 |
| PhpRedis | Catalog encrypted | 64 KiB | 731.8 → 617.3 | 33.16 → 33.25 | 16.92 → 16.91 | 843.9 → 851.9 | 3,237.8 → 3,213.8 |
| PhpRedis | Mixed | 64 KiB | 370.9 → 372.4 | 65.46 → 65.31 | 32.83 → 32.99 | 493.4 → 445.0 | 1,977.3 → 1,977.2 |
| PhpRedis | Mixed encrypted | 64 KiB | 756.5 → 617.3 | 113.33 → 113.10 | 56.37 → 56.37 | 1,062.6 → 1,009.0 | 3,381.8 → 3,293.8 |
| Predis | Catalog | 256 B | 34.4 → 33.6 | 3.09 → 3.14 | 1.64 → 1.73 | 31.0 → 30.4 | 81.9 → 76.0 |
| Predis | Catalog encrypted | 256 B | 36.8 → 35.7 | 4.10 → 4.14 | 2.18 → 2.28 | 31.8 → 29.8 | 89.1 → 88.8 |
| Predis | Catalog | 4 KiB | 62.9 → 64.4 | 4.15 → 4.04 | 2.16 → 2.19 | 56.4 → 43.6 | 260.3 → 259.9 |
| Predis | Catalog encrypted | 4 KiB | 83.8 → 73.3 | 7.02 → 7.02 | 3.65 → 3.78 | 96.2 → 94.7 | 271.0 → 266.4 |
| Predis | Catalog | 64 KiB | 378.9 → 380.4 | 17.83 → 17.90 | 9.26 → 9.21 | 334.8 → 342.6 | 2,076.9 → 2,076.9 |
| Predis | Catalog encrypted | 64 KiB | 731.8 → 617.3 | 33.15 → 33.25 | 16.91 → 16.92 | 921.1 → 912.4 | 3,237.8 → 3,213.4 |
| Predis | Mixed | 64 KiB | 370.9 → 372.4 | 65.45 → 65.26 | 32.83 → 32.95 | 521.5 → 521.6 | 1,977.3 → 1,976.9 |
| Predis | Mixed encrypted | 64 KiB | 756.5 → 617.3 | 113.34 → 113.12 | 56.39 → 56.39 | 1,034.0 → 1,147.0 | 3,381.8 → 3,293.4 |

## Source snapshots

The runner hashes PHP files in the source and configuration directories before starting either variant. The recorded SHA-256 fingerprints let you verify which code ran.

| Variant | Fingerprint |
| --- | --- |
| candidate | `12c0da2ca385b3fbb72d37c845e8efa1bbd90d38da735241ca7ff9cd97eb4a25` |
| v0.3.0 | `97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989` |

## Reproduce

Use a disposable Linux host with Docker, Git, Python 3.10+, GNU patch and the [locked Horizon test app](../TESTING.md#prepare-the-test-app). The commands expect `stock` to point to the absolute path of the Horizon checkout. The run uses Linux taskset and Docker CPU affinity. Replace 2 with an available CPU number on your host. Reserve loopback port 16385 and keep other CPU-intensive processes stopped. Run from the package root.

```sh
set -eu
work=$(mktemp -d)
git clone --branch v0.3.0 --depth 1 \
  https://github.com/0x15f/laravel-redis-id-queue.git "$work/baseline"
for client in phpredis predis; do
    python3 benchmarks/performance.py run "$stock" "$work/baseline" \
        "$work/$client.jsonl" --cpu 2 --client "$client"
    python3 benchmarks/performance.py summarize \
        "$work/$client.jsonl" "$work/$client.csv"
done
python3 benchmarks/performance.py fingerprint .
echo "$work"
```

### Redis memory by key

A separate check measured 150 plain 256-byte catalog jobs in six alternating batches per version and client. The median footprint of queued keys fell by about 30 bytes per job. For this fixture, shorter IDs save ten bytes per entry in each of the ready list, attempts hash and bodies hash. Completed Horizon records retain the original Laravel UUID.

| Client and raw samples | Queued bytes per job | Retained bytes per job |
| --- | ---: | ---: |
| [PhpRedis](../results/memory-phpredis.jsonl) | 3,142.26 → 3,112.21 | 2,001.30 → 2,001.32 |
| [Predis](../results/memory-predis.jsonl) | 3,142.27 → 3,112.29 | 2,001.35 → 2,001.35 |

The test sums Redis `MEMORY USAGE` with `SAMPLES 0` across all keys in an isolated disposable database at each stage. This separates key memory from server-wide changes such as client buffers and allocator overhead. Measure server-wide memory too when sizing a production instance.

The raw samples include stage, key totals, total key bytes, server used memory, client memory and script memory. To rerun on loopback port 16386, use the same baseline and Horizon checkout as above.

```sh
for client in phpredis predis; do
    python3 benchmarks/memory.py "$stock" "$work/baseline" "$work/memory-$client.jsonl" "$client"
done
```

### Offline verification

To rebuild the supplied CSVs without Docker or Redis, use a new output directory.

```sh
work=$(mktemp -d)
for client in phpredis predis; do
    python3 benchmarks/performance.py summarize \
        "results/performance-$client.jsonl" "$work/$client.csv"
    cmp "results/performance-$client.csv" "$work/$client.csv"
done
```
