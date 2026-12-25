# Cost of body mirroring and Horizon recovery

With a 64 KiB catalog payload, enabling both safeguards added **377 Redis protocol bytes per job** compared with the same Zstd queue without them. Redis still transferred 93.3% fewer bytes than stock Horizon. The largest cost of the mirror was memory while jobs were waiting. At 100,000 queued jobs like these, the observed 8.4 KiB increase per job for mirroring alone would add roughly 823 MiB.

| Configuration | Traffic per job | Saved vs stock | Queued KiB/job | Retained KiB/job | Jobs/s (range) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stock Horizon | 540,552 B | — | 161.3 | 80.8 | 78 (70–96) |
| Zstd 3 | 35,715 B | 93.4% | 17.5 | 8.8 | 181 (154–295) |
| Zstd 3 + mirror | 35,715 B | 93.4% | 25.9 | 9.2 | 218 (141–261) |
| Zstd 3 + mirror + receipts | 36,092 B | 93.3% | 25.8 | 9.1 | 175 (100–269) |

The mirror reuses the compressed bytes already sent to Redis. Completion receipts add work when the queue acknowledges a job and again when Horizon confirms the dashboard write. This test measured successful jobs. An outage that delays receipt cleanup will retain more data.

| Configuration | PHP CPU µs/job | Redis CPU µs/job | PHP extra KiB/batch | PHP read CPU µs/job | Redis read CPU µs/job |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stock Horizon | 9,931 | 7,968 | 474.3 | 328 | 97 |
| Zstd 3 | 4,294 | 2,875 | 384.5 | 530 | 73 |
| Zstd 3 + mirror | 3,609 | 2,297 | 384.5 | 519 | 82 |
| Zstd 3 + mirror + receipts | 4,454 | 3,144 | 384.5 | 498 | 56 |

Each row shows medians of five batches of 240 jobs on standalone Redis. Each repetition rotated the four configurations. Throughput varied between batches. All three Zstd throughput ranges overlap, so these results cannot establish that adding a mirror improves speed. Compare within this run. The [original study](../BENCHMARK.md) used a different revision and separate runs.

- Traffic includes enqueue, worker processing, dashboard storage and one full read per job in pages of 25. It excludes replication, TLS and network headers.
- Throughput and the first three resource columns cover sequential enqueue and drain. The last two columns cover the read separately. PHP extra memory is the larger incremental peak of the enqueue and drain phases. The read phase used about 2.03 MiB of additional PHP heap per batch for every configuration.
- Queued and retained memory are changes in total Redis memory after enqueue and after drain, divided by batch size. Both include queue and dashboard data.
- Jobs used synthetic product fields without monitored tags. The run used loopback, compact dashboard storage for all ID drivers and no duplicate suppression middleware. Cluster routing, replica traffic, receipt replay and application business logic were outside this test.

[Raw batches](../results/resilience.jsonl) · [Summary CSV](../results/resilience.csv) · [Benchmark driver](../benchmarks/resilience.py)

## Reproduce

Follow [TESTING.md](../TESTING.md) to prepare the stock Horizon checkout and a disposable loopback Redis on port 16381. **The harness runs FLUSHDB on database 0 of that disposable instance.** Start in the package root, with `stock` set to the checkout path. The runner applies the extra configuration and verification checks to a temporary copy of the Horizon benchmark.

```bash
export REDIS_PORT=16381 BENCH_DISPOSABLE_REDIS_PORT=16381
out=$(mktemp -d)
python3 benchmarks/resilience.py "$stock" "$out/resilience.jsonl"
python3 benchmarks/summary.py "$out/resilience.jsonl" "$out/resilience.csv"
```

The harness verifies job order, payload hashes, dashboard reads, mirror counts and cleanup of queue keys after drain. The summary groups Zstd by configuration using `zstd`, `zstd-mirror` and `zstd-mirror-receipts`.
