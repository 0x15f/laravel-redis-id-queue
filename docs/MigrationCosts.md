# Replication cost of moving due jobs

Moving 100 delayed and 100 expired jobs at once used **79.0% fewer replication bytes** than `7f55613` and v0.3.0. At that batch size, each million transitions would save about 198 MB of replication traffic per replica for this key prefix and ID size. A single move per source saved no replication bytes.

The measured operation is `Store::migrate`. It moves due entries into the ready list and removes expired leases. Redis replicates the effects of the Lua script. Grouping pushes and removals avoids sending many repeated key names and arguments. The candidate also removes sorted set prefixes by rank. The fallback path for servers that deny `ZREMRANGEBYRANK` was outside this benchmark.

| Limit per source | Transitions per call | v0.3.0 and 7f55613 B/move | Candidate B/move | Change |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2 | 265.50 | 265.50 | 0% |
| 100 | 200 | 251.15 | 52.68 | −79.0% |
| 1,000 | 2,000 | 251.01 | 52.55 | −79.1% |

## CPU and elapsed time

Changes below are medians of six paired comparisons against `7f55613`. The last two columns show absolute candidate medians. Client traffic and incremental peak PHP heap stayed the same as `7f55613` for every case. Returning bodies for Horizon still incurred the full payload transfer. At a limit of 1, Predis without bodies was 3.7% slower. Larger batches were consistently faster in the case medians.

| Client | Limit | Bodies | Moves/s | Primary CPU | PHP CPU | Client B/move | Peak KiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | 1 | No | +7.7% | -6.6% | -5.4% | 193.00 | 5.1 |
| PhpRedis | 1 | Yes | +9.6% | -6.9% | -5.7% | 465.00 | 5.1 |
| PhpRedis | 100 | No | +434.7% | -77.8% | -30.2% | 1.94 | 5.1 |
| PhpRedis | 100 | Yes | +112.3% | -44.5% | -16.8% | 273.95 | 114.0 |
| PhpRedis | 1000 | No | +492.2% | -81.5% | -40.9% | 0.19 | 5.1 |
| PhpRedis | 1000 | Yes | +93.2% | -46.6% | -4.8% | 272.20 | 1,084.1 |
| Predis | 1 | No | -3.7% | +5.1% | +8.0% | 193.00 | 3.9 |
| Predis | 1 | Yes | +11.6% | -7.7% | -11.2% | 465.00 | 6.0 |
| Predis | 100 | No | +334.0% | -74.4% | -32.9% | 1.94 | 3.9 |
| Predis | 100 | Yes | +98.8% | -46.3% | -19.6% | 273.95 | 117.5 |
| Predis | 1000 | No | +618.0% | -82.6% | -39.5% | 0.19 | 3.9 |
| Predis | 1000 | Yes | +102.2% | -45.2% | -17.2% | 272.20 | 1,087.7 |

The [summary](../results/migration.csv) includes comparisons against both earlier builds. The [raw samples](../results/migration.jsonl) include source fingerprints.

## Scope

- Each of 216 samples moved 1,000 delayed jobs and 1,000 expired reservations, totaling 432,000 verified transitions. The harness seeded Redis directly with 22-byte IDs and opaque 256-byte bodies, including for v0.3.0, to hold the input constant. One warm-up call on an empty queue preceded each sample. All six build orders ran on each client.
- The harness checked the response, ready order, wakeup counts, lease cleanup, bodies and attempts. It waited for a live replica to catch up and checked the same stored state there. Setup, replica catch-up checks and the final audit were outside the timed loop.
- Replication bytes use the primary's `master_repl_offset` delta. Client bytes come from the queue connection's `CLIENT LIST` network counters. Primary CPU uses Redis user and system deltas and includes background and sampling overhead. Replica CPU is excluded. PHP CPU uses `getrusage()`. Elapsed time includes response verification. Incremental PHP heap excludes the prebuilt expected results.
- This isolates a migration on a shared Boat machine with PHP 8.4.29, Redis 8.12.2, PhpRedis and Predis. PHP, primary and replica shared logical CPU 2. Very short intervals are noisy. There is no TLS, cross-zone latency, packet overhead, job execution or dashboard storage in this measurement. The figures cannot predict total queue savings or a provider bill.

## Reproduce

Use the [locked Horizon checkout](../TESTING.md#prepare-the-test-app) on Linux with Docker, Bash, GNU taskset, Git and Python 3.10+. Set `stock` to its absolute path. Reserve loopback ports 16436 and 16437 on a disposable host. Use an available CPU in the final argument.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/migration.py results/migration.jsonl "$work/replay.csv"
cmp results/migration.csv "$work/replay.csv"
mkdir "$work/base" "$work/previous"
git archive v0.3.0 src config | tar -x -C "$work/base"
git archive 7f55613 src config | tar -x -C "$work/previous"
bash benchmarks/migration.sh "$stock" "$work/base" "$work/previous" . "$work/test.jsonl" 2
python3 benchmarks/migration.py "$work/test.jsonl" "$work/test.csv"
```
