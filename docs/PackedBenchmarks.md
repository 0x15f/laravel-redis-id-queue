# Packed encrypted jobs with Horizon

Enabling `pack_encrypted` lowered protocol traffic in all 60 matched comparisons with the candidate default. **The median reduction was 39.4%**. The 256-byte catalog jobs saved 12.7%, while the 64 KiB binary jobs saved 43.2%. The server held less memory at enqueue in all 60 pairs and after drain in 59. The median reductions were 36.4% queued and 35.5% retained.

Even when the job did not compress, packing reduced the size of Laravel’s encrypted representation. With either Redis client, the 64 KiB binary case dropped from 472,823 to 268,639 bytes per job, including a full dashboard read. For 64 KiB catalog data where Zstd also helped, traffic fell from 61,363 to 37,185 bytes per job.

## CPU and throughput tradeoffs

Compared with the candidate default, the median change with IQ3 across all 60 pairs was +4.3% in jobs per second, +0.8% in PHP CPU and −11.0% in Redis CPU during queue processing. Combined CPU including the dashboard read fell 2.7%. PHP peak memory fell in 30 pairs and stayed unchanged in 30.

- Throughput rose in 38 pairs and fell in 22. Changes ranged from −35.5% to +47.9%. The byte savings were more consistent than the timing estimates.
- With Predis and 4 KiB catalog jobs, median throughput fell from 697 to 674 jobs/s. The paired median increase in combined CPU was 3.4%.
- Small jobs can add dashboard overhead. For 256-byte catalog jobs on PhpRedis, median PHP time per dashboard record rose from 13.3 to 16.0 µs.

Relative to **v0.3.0**, the packed candidate transferred 43.7% fewer bytes, processed 20.9% more jobs per second and used 25.6% less incremental PHP peak memory at the median across 60 matched comparisons. These figures include other candidate optimizations. The comparisons with the candidate default isolate the packing setting.

## What ran

Each case used three variants with the same encrypted job class, `compress_encrypted=true`, Zstd level 3 and a 1,024-byte threshold.

| Variant | Package | Frame for compressible data | Frame for small or incompressible data |
| --- | --- | --- | --- |
| v0.3.0 | [Published baseline](https://github.com/0x15f/laravel-redis-id-queue/tree/v0.3.0) | IQ2 with Zstd | IQ1 without compression |
| Candidate default | Current source with `pack_encrypted=false` | IQ2 with Zstd | IQ1 without compression |
| IQ3 | Same source with `pack_encrypted=true` | IQ3 with Zstd | IQ3 without compression |

The 256-byte catalog field fell below the threshold. A deterministic 64 KiB random binary field did not compress enough to use Zstd. Both cases saved bytes by packing the existing encrypted representation. Codec `none` here means no compression. Laravel still authenticates and decrypts the command during normal job execution. Retain the keys for every outstanding job and retry. A missing key for one of these commands can fail a job during execution. Install compatible readers before enabling IQ3 writes. See the [encrypted job guide](Encryption.md).

The test ran 150 jobs per batch using all six orderings of the three variants for each input and Redis client. That totals 27,000 measured jobs across 180 fresh PHP processes. A comparison pairs the same client, input and repetition. Throughput divides job count by sequential enqueue and drain time. The tables show medians of measurements and medians of paired percentage changes. The latter can differ from the ratio of medians.

Both the queue and compact Horizon history ran on one isolated standalone Redis 8.12.2 server with no monitored tags, mirrors, completion receipts or pending-frame reuse. Each setting used Laravel 13.48.0, Horizon 5.52.0, PHP 8.4.29 and either PhpRedis 6.3.0 or Predis 3.8.2. Both PHP and Redis ran on logical CPU 2 on a shared Linux host. These timings include client and loopback costs. Host contention, network latency and real job handlers can change the tradeoffs.

Input sizes refer to a single field before serialization and encryption. The [catalog and mixed fixtures](../benchmarks/Fixtures.php) simulate product data and alternating 128-byte blocks of product data and pseudorandom Base64. Binary uses reproducible pseudorandom bytes. Each untimed replay checked frame versions, codec markers, identical queue and compact history frames and exact recovery of the serialized command with Laravel’s encrypter. Workers checked job order and field hashes. A separate dashboard pass verified the decrypted contents of every record.

Traffic counts Redis protocol bytes in both directions during enqueue, worker drain and one full dashboard read per job in pages of 25. It excludes TCP, TLS, replication and persistence. The [raw batches](../results/packed.jsonl) include each phase’s counters. The [summary CSV](../results/packed.csv) includes throughput ranges and per-case changes relative to both controls.

## Traffic and throughput

Three-value cells show medians for **v0.3.0 → candidate default → IQ3**. Percentages compare IQ3 with the candidate default. CPU changes cover enqueue and drain. Full CPU adds one dashboard read per job.

| Client | Field | Traffic B/job | Change | Jobs/s | PHP CPU | Redis CPU | Full CPU |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog 256 B | 8,991 → 8,594 → 7,507 | -12.7% | 946 → 1,045 → 1,057 | -4.8% | -8.1% | -6.0% |
| PhpRedis | Catalog 4 KiB | 13,611 → 13,214 → 10,101 | -23.6% | 674 → 712 → 753 | -2.7% | -11.2% | -5.5% |
| PhpRedis | Catalog 64 KiB | 61,759 → 61,363 → 37,185 | -39.4% | 288 → 315 → 336 | +2.7% | -1.6% | -0.2% |
| PhpRedis | Mixed 64 KiB | 228,173 → 227,777 → 130,801 | -42.6% | 222 → 254 → 262 | +1.7% | -13.0% | -1.1% |
| PhpRedis | Binary 64 KiB | 473,218 → 472,823 → 268,639 | -43.2% | 259 → 295 → 360 | -1.8% | -24.8% | -11.0% |
| Predis | Catalog 256 B | 17,083 → 8,595 → 7,507 | -12.7% | 839 → 903 → 949 | +4.3% | -2.9% | -0.2% |
| Predis | Catalog 4 KiB | 21,703 → 13,214 → 10,101 | -23.6% | 525 → 697 → 674 | +4.6% | -0.2% | +3.4% |
| Predis | Catalog 64 KiB | 69,851 → 61,363 → 37,185 | -39.4% | 246 → 302 → 299 | +0.2% | -1.0% | -0.5% |
| Predis | Mixed 64 KiB | 236,265 → 227,778 → 130,801 | -42.6% | 217 → 232 → 261 | -1.6% | -17.7% | -3.4% |
| Predis | Binary 64 KiB | 481,310 → 472,823 → 268,639 | -43.2% | 249 → 273 → 320 | -2.1% | -21.7% | -8.3% |

## Memory

Peak PHP memory is the larger incremental peak of the enqueue and drain phases per batch. Redis memory is the server-wide change in used memory per job after enqueue and after drain. Both measurements include Horizon. Small changes in server memory can reflect allocator behavior and client buffers.

| Client | Field | PHP peak KiB | Redis queued KiB/job | Redis retained KiB/job |
| --- | --- | ---: | ---: | ---: |
| PhpRedis | Catalog 256 B | 34.8 → 34.4 → 34.1 | 4.1 → 4.0 → 3.4 | 2.1 → 2.1 → 1.9 |
| PhpRedis | Catalog 4 KiB | 83.8 → 65.3 → 65.3 | 7.0 → 6.9 → 5.1 | 3.8 → 3.8 → 2.8 |
| PhpRedis | Catalog 64 KiB | 731.8 → 501.3 → 501.3 | 33.2 → 33.0 → 21.0 | 16.9 → 16.7 → 10.9 |
| PhpRedis | Mixed 64 KiB | 756.5 → 501.3 → 501.3 | 113.3 → 112.9 → 64.9 | 56.4 → 56.3 → 32.3 |
| PhpRedis | Binary 64 KiB | 759.2 → 606.7 → 548.8 | 256.9 → 256.9 → 161.4 | 127.4 → 127.4 → 80.0 |
| Predis | Catalog 256 B | 36.8 → 35.7 → 35.0 | 4.1 → 3.9 → 3.4 | 2.2 → 2.1 → 1.9 |
| Predis | Catalog 4 KiB | 83.8 → 65.3 → 65.3 | 7.0 → 6.8 → 5.1 | 3.8 → 3.8 → 2.8 |
| Predis | Catalog 64 KiB | 731.8 → 501.3 → 501.3 | 33.2 → 33.0 → 21.2 | 16.8 → 16.8 → 10.9 |
| Predis | Mixed 64 KiB | 756.5 → 544.8 → 501.3 | 113.1 → 113.3 → 65.0 | 56.7 → 56.3 → 32.6 |
| Predis | Binary 64 KiB | 759.2 → 724.8 → 580.8 | 256.9 → 256.9 → 161.7 | 127.4 → 127.4 → 80.0 |

## Queue CPU and dashboard reads

Queue CPU is user plus system time per job for enqueue and drain. Dashboard CPU is measured separately on pages of 25 jobs and includes JSON parsing. The extra pass that decrypts every command runs outside the timed read.

| Client | Field | Queue PHP µs/job | Queue Redis µs/job | Dashboard PHP µs/job | Dashboard peak KiB |
| --- | --- | ---: | ---: | ---: | ---: |
| PhpRedis | Catalog 256 B | 669 → 598 → 592 | 372 → 363 → 345 | 15.4 → 13.3 → 16.0 | 92.5 → 88.4 → 88.0 |
| PhpRedis | Catalog 4 KiB | 1,019 → 949 → 913 | 450 → 456 → 415 | 129.3 → 118.7 → 124.5 | 271.0 → 266.1 → 265.1 |
| PhpRedis | Catalog 64 KiB | 2,883 → 2,451 → 2,465 | 592 → 571 → 521 | 890.4 → 944.9 → 874.1 | 3,237.8 → 3,213.1 → 3,209.1 |
| PhpRedis | Mixed 64 KiB | 3,624 → 3,082 → 3,075 | 901 → 851 → 742 | 1,027.0 → 982.3 → 999.5 | 3,381.8 → 3,293.1 → 3,269.1 |
| PhpRedis | Binary 64 KiB | 2,650 → 2,300 → 1,989 | 1,206 → 1,123 → 799 | 570.4 → 561.2 → 490.6 | 3,181.3 → 3,180.5 → 3,172.9 |
| Predis | Catalog 256 B | 778 → 715 → 699 | 427 → 398 → 363 | 27.7 → 27.0 → 30.2 | 89.1 → 88.4 → 88.0 |
| Predis | Catalog 4 KiB | 1,285 → 1,005 → 1,045 | 547 → 427 → 430 | 146.9 → 134.0 → 147.7 | 271.0 → 266.1 → 265.1 |
| Predis | Catalog 64 KiB | 3,341 → 2,675 → 2,773 | 748 → 625 → 576 | 910.5 → 919.3 → 904.5 | 3,237.8 → 3,213.1 → 3,209.1 |
| Predis | Mixed 64 KiB | 3,703 → 3,393 → 3,123 | 913 → 914 → 710 | 1,106.2 → 994.1 → 1,026.6 | 3,381.8 → 3,293.1 → 3,269.1 |
| Predis | Binary 64 KiB | 2,828 → 2,472 → 2,201 | 1,212 → 1,184 → 922 | 595.1 → 593.5 → 612.4 | 3,181.3 → 3,180.5 → 3,172.9 |

## Source snapshots

Both candidate settings ran against one snapshot. Fingerprints cover the PHP files in the source and configuration directories.

| Code | SHA-256 |
| --- | --- |
| v0.3.0 | `97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989` |
| Candidate | `b683d3a7424f4129251b16ecb4c8ad6dee9581a929002b26952bdb6096f95385` |

## Reproduce

Use a disposable Linux host with Docker, taskset, GNU patch, Python 3.10+ and the [locked Horizon test app](../TESTING.md#prepare-the-test-app). Set `stock` to its absolute checkout path. Reserve loopback port 16431 and use an available logical CPU. Run from the package root.

```sh
set -eu
work=$(mktemp -d)
git clone --depth 1 --branch v0.3.0 \
    https://github.com/0x15f/laravel-redis-id-queue.git "$work/baseline"
python3 benchmarks/packed.py "$work/packed.jsonl" "$work/packed.csv" \
    --horizon "$stock" --baseline "$work/baseline" --cpu 2
python3 benchmarks/performance.py fingerprint .
```

To rebuild the supplied CSV offline, omit the checkout arguments.

```sh
work=$(mktemp -d)
python3 benchmarks/packed.py results/packed.jsonl "$work/packed.csv"
cmp results/packed.csv "$work/packed.csv"
```
