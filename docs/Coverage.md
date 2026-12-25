# Plain queues, monitored tags and incompressible jobs

Seven of the eight additional workloads improved median throughput over v0.3.0. The exception was the 256-byte Predis queue with compression disabled. Throughput fell 3.6% and PHP CPU rose 6.0% for that case, although Redis traffic fell 58.3%. The four batches ranged from 1,481 to 3,741 jobs/s on the candidate and 3,231 to 3,908 on v0.3.0. The [longer retest](#small-predis-retest) below found a different result.

| Client | Workload | Jobs/s | PHP µs/job | Redis µs/job | Traffic B/job | PHP peak KiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Small | 3,304 → 3,933 | 191 → 166 | 116 → 99 | 3,416 → 3,020 | 19.3 → 19.1 |
| PhpRedis | Plain | 2,693 → 3,498 | 257 → 195 | 119 → 96 | 4,089 → 3,693 | 41.7 → 41.8 |
| PhpRedis | Tagged | 968 → 1,214 | 664 → 499 | 357 → 328 | 11,181 → 10,785 | 52.5 → 44.6 |
| PhpRedis | Binary | 255 → 319 | 2,773 → 2,108 | 1,108 → 1,031 | 473,928 → 473,532 | 746.9 → 592.9 |
| Predis | Small | 3,655 → 3,524 | 177 → 188 | 101 → 99 | 7,250 → 3,020 | 19.3 → 19.1 |
| Predis | Plain | 2,417 → 2,902 | 290 → 246 | 128 → 109 | 7,923 → 3,693 | 41.7 → 41.8 |
| Predis | Tagged | 836 → 1,056 | 793 → 641 | 406 → 325 | 20,585 → 10,784 | 52.5 → 45.5 |
| Predis | Binary | 230 → 280 | 3,112 → 2,360 | 1,185 → 1,068 | 483,332 → 473,530 | 746.9 → 711.0 |

Each cell shows the median for **v0.3.0 → candidate**. PHP and Redis CPU cover enqueue and drain. Throughput uses the same phases. PHP peak is the larger incremental allocation peak of the two phases per batch. Traffic counts Redis protocol bytes in both directions, including one full dashboard read for monitored jobs. Replication, TLS and transport overhead are excluded. The [CSV](../results/coverage.csv) includes throughput ranges, CPU including reads, and changes in server-wide memory per job. For the plain queue, a zero key count after drain is required. Small signed memory deltas can still occur as client buffers change.

- **Small** uses `redis-id` with a 256-byte catalog field and compression disabled.
- **Plain** uses `redis-id` with a 4 KiB catalog field and Zstd level 3. Both clients allocated 104 bytes more at peak than v0.3.0.
- **Tagged** uses `horizon-id`, one monitored tag and LZ4 for a 4 KiB catalog field. Every job compressed.
- **Binary** uses `horizon-id`, one monitored tag and an unchanged `ShouldBeEncrypted` job containing 64 KiB of deterministic pseudorandom bytes. Zstd level 3 was enabled for encrypted commands. Every sample kept the original encrypted command because compression failed the savings threshold. Traffic fell just 0.08% on PhpRedis and 2.03% on Predis.

Both plain queues ran inside the same Testbench application with Horizon installed and dashboard writes disabled. Neither produced any history. The monitored cases used compact dashboard storage with pending frame reuse disabled. The runner checked every command hash, order, codec decision, queue cleanup and worker timer cleanup. For monitored jobs it also checked tag counts and compared the queued bytes and completed history to the expected content.

Each version ran four batches of 60 jobs per client and workload in alternating order, totaling 3,840 measured jobs. An untimed inspection replay and five warm-up jobs preceded each batch. The [raw samples](../results/coverage.jsonl) include source fingerprints. PHP and an isolated Redis container shared logical CPU 1 on the same Linux host as the [main benchmark](Performance.md), which used CPU 2. Other processes on the host can affect timing. Compare versions within each workload.

## Small Predis retest

We repeated the 256-byte Predis workload on the same code snapshots in 16 alternating pairs of 500 jobs per version (16,000 measured jobs). Median throughput rose from 3,420 to 3,933 jobs/s. The candidate was faster in 12 of 16 pairs. The median within-pair gain was 15.0%, with the middle half spanning +4.4% to +28.6%. The short-run slowdown did not persist, though timing remained variable.

Median PHP CPU fell from 180 to 165 µs/job and Redis CPU from 111 to 89 µs/job. Redis traffic fell from 7,252 to 3,022 B/job and peak PHP allocation from 58,336 to 57,664 bytes per batch. See the [raw pairs](../results/coverage.small.jsonl) and [medians](../results/coverage.small.csv). To compute the spread, divide candidate jobs/s by v0.3.0 jobs/s within each repetition, subtract one and take inclusive quartiles.

## Reproduce

Use the [locked test app](../TESTING.md#prepare-the-test-app), Docker, taskset, GNU patch and Python 3.10+. Reserve loopback port 16389 and choose an available logical CPU. Set `stock` to the absolute path of the Horizon checkout, then run from the repository root.

```sh
set -eu
work=$(mktemp -d)
git clone --depth 1 --branch v0.3.0 https://github.com/0x15f/laravel-redis-id-queue.git "$work/baseline"
python3 benchmarks/coverage.py run "$stock" "$work/baseline" "$work/coverage.jsonl" --cpu 1
python3 benchmarks/coverage.py summarize "$work/coverage.jsonl" "$work/coverage.csv"
python3 benchmarks/coverage.py run "$stock" "$work/baseline" "$work/small.jsonl" --cpu 1 --small-predis
python3 benchmarks/coverage.py summarize "$work/small.jsonl" "$work/small.csv" --small-predis
```

To rebuild the published CSV offline use `python3 benchmarks/coverage.py summarize results/coverage.jsonl "$work/rebuilt.csv"` with an empty working directory assigned to `work`.
