# Inspecting the pending queue

A call to `pendingJobs()` returns every waiting job. For a queue of 100 jobs with 64 KiB mixed fields, peak PHP allocations during inspection fell by **31–32%** versus v0.3.0. PHP CPU time fell by **80–81% for plain jobs** and **45% for encrypted jobs**. The driver releases Redis reply rows as it goes and constructs Laravel inspection records from decoded arrays, avoiding an intermediate JSON round trip.

These numbers apply to inspecting a backlog. A worker reserving a single job and a Horizon user viewing a page of job history use different paths. The [processing and dashboard benchmarks](Dispatch.md) cover those operations.

## Results

Each cell shows medians in **v0.3.0 → 5587050 → candidate** order. Time and memory refer to a single inspection of all 100 jobs.

| Client | Jobs | PHP peak, MiB | PHP held, MiB | PHP CPU, ms | Elapsed, ms |
| --- | --- | ---: | ---: | ---: | ---: |
| PhpRedis | Plain | 10.26 → 10.26 → 7.07 | 7.00 → 7.00 → 6.93 | 37.79 → 39.73 → 7.45 | 43.56 → 45.77 → 13.41 |
| PhpRedis | Encrypted | 17.56 → 17.47 → 11.96 | 11.69 → 11.69 → 11.61 | 87.04 → 89.87 → 47.98 | 99.98 → 100.26 → 58.52 |
| Predis | Plain | 10.26 → 10.26 → 7.07 | 7.00 → 7.00 → 6.93 | 40.34 → 41.06 → 7.76 | 46.56 → 47.41 → 13.75 |
| Predis | Encrypted | 17.56 → 17.47 → 11.96 | 11.69 → 11.69 → 11.61 | 91.22 → 90.38 → 49.95 | 103.09 → 101.83 → 61.10 |

Peak and held memory are increments reported by the PHP allocator relative to the start of the call. Held memory includes the entire collection returned to the caller. This API still scales with the total backlog size. Native extension memory, process RSS and Redis memory are outside these figures.

## Method

The [fixture](../benchmarks/Fixtures.php) alternates catalog text with pseudorandom Base64. Each job had one 65,536-byte field and an index. The encrypted class implements `ShouldBeEncrypted`. Both used Zstd level 3 and compact Horizon storage without monitored tags. The harness verified IQ1 frames for plain jobs and IQ2 for encrypted jobs. It checked order, UUIDs, names, queue, timestamps, attempts, original serialized command hashes and unchanged ready-list members. It also verified that no job moved into the reserved or delayed queues.

Each client ran each version six times in all six possible orders, with a fresh PHP process per version and repetition. Each process enqueued 100 plain jobs, warmed the inspection once, measured one inspection and verified the results before repeating with 100 encrypted jobs. This gives 72 measured calls covering 7,200 jobs. Setup, command verification and cleanup are outside the timed region. PHP and the isolated loopback Redis server shared logical CPU 1. Elapsed time depends on CPU scheduling and network latency.

The [raw measurements](../results/inspection.jsonl) record allocator bytes, elapsed microseconds in `elapsed`, PHP user plus system CPU microseconds in `spent`, and the source fingerprint for each variant. The previous variant is the tree of local commit `5587050` with source fingerprint `2e2a61cae910736bd2c2dd09076b5176d849c572aa0e470bf91c1849382dbed3`.

## Reproduce

Use the [locked Horizon fixture](../TESTING.md#prepare-the-test-app), Linux, Python 3.10+, Docker and taskset. Reserve loopback port 16420. Run from the candidate repository with the v0.3.0 tag and the local performance branch history available. Set `stock` to the Horizon checkout path. Replace CPU 1 with an available logical CPU if needed.

```sh
set -eu
work=$(mktemp -d)
mkdir "$work/base" "$work/previous"
git archive v0.3.0 | tar -x -C "$work/base"
git archive 5587050 | tar -x -C "$work/previous"
python3 benchmarks/inspection.py "$stock" "$work/base" "$work/previous" . \
    "$work/inspection.jsonl" --cpu 1
```

The summary prints client, encryption flag, version, peak MiB, held MiB, CPU milliseconds and elapsed milliseconds.
