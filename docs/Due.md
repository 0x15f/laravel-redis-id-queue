# Delayed jobs and retries

Compared with v0.3.0, median throughput increased **18.3%** across the 18 delayed and retry cases. PHP CPU fell 15.7%, Redis CPU fell 6.8%, and Redis traffic fell 17.4%. These are medians of the per-case paired changes, with each case weighted equally. The 256-byte PhpRedis case used 8.5% more Redis CPU and its absolute median throughput was nearly unchanged. Both clients used 1.6% more peak PHP memory on the plain 4 KiB single case.

Compared with the previous candidate, **single Horizon migrations cut worker traffic by 22.0% to 48.9%**. Redis can omit the second download of the first migrated body if its bytes still match the worker's copy. Including enqueue and dashboard reads, this saved 11.2% to 19.7%. For batches, only the first reservation can avoid the download. Traffic fell about 0.2%, while releasing each encoded body as it was processed cut peak PHP allocations by 14.2% to 16.7%. Horizon retry traffic was essentially unchanged because previously ready jobs usually took precedence over the released job.

Plain queues reserved the next job during migration, saving about 450 bytes per job on both single and retry workloads compared with the previous candidate. Across all 18 cases, median throughput increased 0.7% over that candidate, PHP CPU fell 0.8%, Redis CPU rose 0.7% and traffic fell 10.8%. Seven cases had lower paired throughput. The timing variation across runs makes small differences difficult to interpret.

## Workloads

A **single** run enqueued 100 jobs with `later(0)` and set `migration_batch_size` to one, so one job was due at each pop. A **batch** run used the same delay and a limit of 100. The driver also bounds the bytes migrated per call. For the 64 KiB mixed input that limit can split the batch. A **retry** run enqueued 100 ready jobs. Every handler released once with `release(0)` and completed on its second attempt, with a migration limit of one.

The plain queue used `redis-id` with no Horizon history. The other cases used `horizon-id` with compact history and no monitored tags. Zstd level 3 and encrypted compression were enabled, with a 1,024-byte threshold. The 256-byte catalog case stayed below the threshold. All larger jobs compressed. The 4 KiB inputs contained catalog data and 64 KiB inputs mixed catalog and pseudorandom Base64 text. Input size describes one job property.

Each cell shows **v0.3.0 → previous candidate (5587050) → current candidate**. Jobs/s and CPU cover enqueue and worker drain, including the first attempt on retry. PHP peak is the larger incremental PHP allocation peak of those two phases per 100-job batch. Redis protocol traffic includes a full dashboard read for Horizon jobs. It excludes replication, TCP and TLS. The [CSV](../results/due.csv) separates drain traffic from total traffic and includes combined CPU with reads and changes in server-wide Redis memory. The [raw samples](../results/due.jsonl) include every source fingerprint.

### PhpRedis

| Workload | Jobs/s | PHP µs/job | Redis µs/job | PHP peak KiB | Traffic B/job |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain queue single, 4 KiB | 3,910 → 4,075 → 4,489 | 178 → 165 → 152 | 80 → 83 → 72 | 45.5 → 46.2 → 46.2 | 4,112 → 4,166 → 3,716 |
| Plain queue retry, 4 KiB encrypted | 1,561 → 1,766 → 1,891 | 490 → 431 → 409 | 152 → 137 → 122 | 66.4 → 55.2 → 55.2 | 10,365 → 10,033 → 9,583 |
| Horizon single, 256 B | 1,728 → 1,927 → 1,726 | 390 → 336 → 369 | 191 → 187 → 211 | 52.6 → 48.2 → 48.2 | 8,537 → 8,591 → 7,630 |
| Horizon single, 4 KiB | 1,375 → 1,670 → 1,542 | 511 → 406 → 430 | 218 → 195 → 220 | 83.6 → 68.7 → 68.7 | 9,922 → 9,977 → 8,739 |
| Horizon single, 4 KiB encrypted | 1,087 → 1,243 → 1,235 | 686 → 581 → 580 | 235 → 225 → 232 | 95.8 → 84.7 → 84.7 | 16,527 → 16,581 → 14,021 |
| Horizon single, 64 KiB encrypted | 213 → 257 → 271 | 3,983 → 3,186 → 3,004 | 725 → 711 → 692 | 883.6 → 508.8 → 508.8 | 284,766 → 284,821 → 228,613 |
| Horizon batch, 4 KiB encrypted | 1,215 → 1,311 → 1,373 | 620 → 556 → 532 | 206 → 209 → 199 | 2,289.3 → 2,199.3 → 1,881.7 | 16,418 → 16,027 → 16,001 |
| Horizon batch, 64 KiB encrypted | 237 → 275 → 292 | 3,629 → 3,032 → 2,843 | 600 → 613 → 584 | 5,532.0 → 5,141.1 → 4,283.9 | 284,663 → 284,294 → 283,733 |
| Horizon retry, 4 KiB encrypted | 802 → 909 → 913 | 927 → 800 → 793 | 322 → 302 → 305 | 91.9 → 79.2 → 79.2 | 20,726 → 20,394 → 20,394 |

### Predis

| Workload | Jobs/s | PHP µs/job | Redis µs/job | PHP peak KiB | Traffic B/job |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain queue single, 4 KiB | 3,683 → 3,842 → 4,263 | 190 → 183 → 167 | 83 → 79 → 69 | 45.5 → 46.2 → 46.2 | 7,946 → 4,166 → 3,716 |
| Plain queue retry, 4 KiB encrypted | 1,417 → 1,503 → 1,633 | 536 → 510 → 478 | 173 → 157 → 136 | 66.4 → 55.2 → 55.2 | 16,926 → 10,033 → 9,583 |
| Horizon single, 256 B | 1,484 → 1,625 → 1,809 | 457 → 415 → 373 | 221 → 203 → 182 | 52.6 → 48.2 → 48.2 | 18,296 → 8,591 → 7,630 |
| Horizon single, 4 KiB | 1,088 → 1,448 → 1,454 | 642 → 481 → 480 | 279 → 211 → 213 | 83.6 → 68.7 → 68.7 | 19,681 → 9,977 → 8,738 |
| Horizon single, 4 KiB encrypted | 873 → 1,103 → 1,118 | 849 → 666 → 659 | 300 → 246 → 238 | 95.8 → 84.7 → 84.8 | 26,286 → 16,581 → 14,021 |
| Horizon single, 64 KiB encrypted | 216 → 271 → 264 | 3,926 → 3,042 → 3,082 | 704 → 657 → 702 | 883.6 → 535.4 → 535.4 | 294,526 → 284,820 → 228,614 |
| Horizon batch, 4 KiB encrypted | 1,027 → 1,282 → 1,249 | 730 → 583 → 596 | 246 → 200 → 206 | 2,322.4 → 2,232.5 → 1,914.9 | 24,527 → 16,027 → 16,002 |
| Horizon batch, 64 KiB encrypted | 230 → 273 → 282 | 3,703 → 3,043 → 2,941 | 639 → 612 → 607 | 5,532.0 → 5,141.1 → 4,283.9 | 292,855 → 284,294 → 283,732 |
| Horizon retry, 4 KiB encrypted | 705 → 847 → 842 | 1,054 → 879 → 882 | 372 → 304 → 307 | 91.9 → 79.2 → 79.3 | 36,546 → 20,394 → 20,394 |

## Method

We used the [same test application](Performance.md#what-the-measurements-cover) on Linux, with PHP and an isolated loopback Redis pinned to logical CPU 3. Each client and case ran six matched groups in all six orders of the three versions. Each version ran in a fresh PHP process with a separate untimed inspection of the same job fixtures on the ready list and five warm-up jobs. The tables show per-version medians. Percentage changes use the median of the six within-group ratios, which can differ from ratios of the displayed medians. Shared-host scheduling and local network latency limit timing comparisons.

Across 32,400 measured jobs and 39,600 attempts the runner checked payload hashes, attempts, unique IDs, empty queues, quarantine and worker timers. For Horizon, every delayed job had a migration event before reservation, every retry had a migration between attempts, and every completed record had the expected command and attempt count. These runs use one worker. They measure the cost of due jobs and immediate retries without simulating a production backlog or worker contention.

## Reproduce

Use the [locked test app](../TESTING.md#prepare-the-test-app), Linux, taskset, Python 3.10+, Docker and GNU patch. Run from the candidate checkout with both reference revisions in Git history, set `stock` to the absolute Horizon checkout path and reserve loopback port 16419. Choose an available logical CPU.

```sh
set -eu
work=$(mktemp -d)
mkdir "$work/baseline" "$work/previous"
git archive v0.3.0 src config | tar -x -C "$work/baseline"
git archive 5587050 src config | tar -x -C "$work/previous"
python3 benchmarks/due.py "$work/due.jsonl" "$work/due.csv" --cpu 3 \
    --horizon "$stock" --baseline "$work/baseline" --previous "$work/previous"
```

To check the published CSV offline, use a fresh output path.

```sh
work=$(mktemp -d)
python3 benchmarks/due.py results/due.jsonl "$work/due.csv"
cmp results/due.csv "$work/due.csv"
```
