# Job delivery with compact Horizon storage

Compared with `1be184a`, the previous build, the driver sent **about 70 fewer bytes per job without monitored tags and 105 fewer with a monitored tag**. Across one billion jobs that is roughly 70–105 GB of application requests if all those writes cross zones. The saving per job is nearly fixed, so it matters less for large payloads. The test does not predict the percentage change on a specific network bill.

With the same configuration on all three builds, throughput rose 13.75% at the median against v0.3.0 and fell 0.74% against `1be184a`. The new changes saved traffic in every case. Treat the throughput result as a tradeoff.

| Reference and workload | Jobs/s | PHP CPU | Redis CPU | Full CPU | Peak PHP heap | Client traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| v0.3.0, all 16 cases | +13.75% | −15.54% | −10.76% | −11.34% | −12.18% | −6.17% |
| v0.3.0, 12 without monitored tags | +14.26% | −15.39% | −11.66% | −12.17% | −11.99% | −6.05% |
| v0.3.0, 4 with monitored tags | +12.34% | −15.54% | −8.40% | −10.45% | −17.88% | −24.04% |
| v0.3.0, 8 encrypted | +11.55% | −10.33% | −10.76% | −9.78% | −23.68% | −4.67% |
| `1be184a`, all 16 cases | −0.74% | −0.04% | +0.82% | +0.02% | unchanged | −0.79% |
| `1be184a`, 12 without monitored tags | −0.96% | +0.16% | +0.86% | +0.02% | unchanged | −0.67% |
| `1be184a`, 4 with monitored tags | +0.02% | −0.92% | +0.25% | −0.20% | unchanged | −0.99% |
| `1be184a`, 8 encrypted | −1.03% | +0.55% | +1.26% | +0.90% | unchanged | −0.64% |

All 16 cases were faster than v0.3.0. The smallest gain was 9.08% for encrypted 64 KiB mixed jobs on PhpRedis. Six cases were faster than `1be184a`. The largest slowdown was 2.35% for encrypted 4 KiB jobs on Predis without monitored tags. The two 64 KiB encrypted cases averaged 1.59% less dashboard PHP CPU than `1be184a`, with little change to throughput.

Queued Redis key memory fell 0.61% against v0.3.0. Retained key memory barely changed. Neither showed a material change against `1be184a`. Separate measurements cover [optional history timestamps](History.md) and [sparse attempt counters](Counters.md). The comparison here keeps both builds on the same settings.

The 99.99% throughput goal remains 86.24 percentage points away at the median. A 99.99% traffic reduction for the 256 B plain PhpRedis case would allow less than one byte per job, down from 7,227. The current protocol sends multiple Redis commands and a complete retrievable job per delivery.

## What changed

No application changes or new flags are needed. The queue and Horizon record formats are identical to `1be184a`. The same lease checks, expiry rules and Redis keys apply. Workers calculate a receipt deadline only when receipts are enabled. The driver passes argument lists directly to the Redis script executor where it already has the full list.

For standard PhpRedis and Predis clients, the job ID is already the suffix of the Horizon key. The dispatch and completion scripts receive its byte length instead of a second copy of the ID. For a Laravel UUID, a 36-byte string becomes a two-byte length value, and the Redis bulk length loses one digit. This saves **35 bytes per call**, or 70 bytes for dispatch and completion. Jobs with monitored tags save another 35 bytes on the monitored index update. Custom processors can rewrite keys. They receive the full ID with a one-byte marker.

### Job JSON

Laravel and Horizon still receive JSON with the original encoding options. For validated payloads with a command of at least 16 KiB containing only letters, digits, `+` and `=`, PHP encodes the metadata first and inserts the command into its empty slot. The allowed characters need no JSON escaping. References, ambiguous slots, ordinary serialized objects, slash-bearing strings and other characters take the normal path. No changes to Laravel encryption, authentication, keys or command serialization are involved.

The [encoding test](../results/event-json.csv) isolates this step and compares the output byte for byte. These times include the comparison. They exclude Redis, encryption, decryption, compression, job execution and the rest of the worker.

| Command | Native PHP | New encoder | CPU change | Extra peak allocation |
| --- | ---: | ---: | ---: | ---: |
| Eligible 16 KiB | 9.99 µs | 7.04 µs | −29.53% | +944 B |
| Eligible 64 KiB | 39.84 µs | 25.88 µs | −35.06% | +944 B |
| Eligible 1 MiB | 665.38 µs | 421.62 µs | −36.63% | +944 B |
| 64 KiB ending in a slash | 40.59 µs | 40.66 µs | +0.17% | 0 B |
| Serialized object prefix, 64 KiB | 122.83 µs | 123.19 µs | +0.30% | 0 B |

An early version scanned the whole alphabet before rejecting a trailing slash. A separate slash check reduced the 64 KiB fallback penalty from about 51% in that pilot to below 1% in the final sample. The 16 KiB slash case was 4.89% slower. Other late disallowed characters can still incur both a scan and an encode. The optimization does not apply to deferred JSON snapshots.

## Delayed jobs and replication

The [replica test](../results/delivery-replica.csv) ran 7,500 delayed jobs on PhpRedis with one live Redis replica. These jobs had no monitored tags. Application traffic fell by 68.65–70.11 bytes per job across the six input cases compared with `1be184a`. The replication stream changed by less than 1.4 bytes per job in either direction. Redis still stores and replicates the full IDs. Small variations reflect differences in timestamps and compressed frame lengths.

For the three encrypted cases, switching on [IQ3 packing](Encryption.md#pack-encrypted-commands) saved a further 14.04–42.67% in application traffic and 9.77–42.00% on the replica compared with IQ2 on this build. This is a separate, previously available option. It requires upgrading all readers first. Count only links that cross zones when estimating a bill.

## How to interpret the numbers

The [immediate benchmark](../results/delivery.csv) covers 31,320 synthetic jobs. Each of 16 input cases ran in all six orders of v0.3.0, `1be184a` and this build. For each case we compare the six-run medians. Each case has the same weight in the aggregate. The test uses catalog fields of 256 B or 4 KiB and a 64 KiB mixed field. Four cases add a monitored tag to the 4 KiB input. Eight use encrypted Laravel commands.

Jobs/s and PHP and Redis CPU cover dispatch and worker drain. Client traffic and full CPU also include one dashboard read per job, in pages of up to 25. PHP peak is the larger incremental heap peak during dispatch or drain. Redis memory sums per-key `MEMORY USAGE ... SAMPLES 0` while queued or after completion, including Horizon indexes. It excludes server buffers and allocator overhead outside the keys. Local timings can vary with host load. These tests exclude business logic, TLS, cloud fees and cross-zone latency.

All queue runs used native macOS, Redis 8.2.3 with the libc allocator, PHP 8.5.13, Laravel 13.48, Horizon 5.52, PhpRedis 6.3.0 or Predis 3.8.2, Zstd level 3 and a 1 KiB threshold. Encrypted compression was enabled. Dashboard timestamps stayed on. Sparse attempts, lazy events, pending frame reuse and receipts stayed off. Only the labeled replica cases used IQ3.

The final code passed 201 history checks on PhpRedis and 203 on Predis, each standalone and on a three-primary Cluster. The [tests](../tests/history.php) cover numeric, long and multibyte IDs, missing hashes, failure, retry and monitored indexes. Predis also ran with a processor that appends a suffix. Both clients passed v0.3.0 checks in both worker directions, migration, codec and pressure tests. Four consumers completed 400 distinct jobs after 100 releases. These results do not establish exactly-once delivery or verify a production deployment.

## Reproduce

From the package root with Python 3.10 or newer, verify the raw samples against the pinned source fingerprints and regenerate the CSV summaries. The PHP encoding test can run independently on PHP 8.3 or later.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/delivery.jsonl "$work/delivery.csv" --delivery
cmp results/delivery.csv "$work/delivery.csv"
python3 benchmarks/replication.py results/delivery-replica.jsonl "$work/replica.csv" --delivery
cmp results/delivery-replica.csv "$work/replica.csv"
php benchmarks/event-json.php > "$work/event-json.csv"
```

For fresh runs, prepare the [locked Horizon app](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use the measured source tree with fingerprint `14c941af26d60e3f1b663b8197393a0611d5c723db385c36371a4fa96f8023ff`. The immediate benchmark **flushes the database and script cache** on a dedicated Redis instance on loopback port 16386. Set `socket` to that instance's private Unix socket.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 1be184a
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
test -n "$id"
python3 benchmarks/counters.py "$work/delivery.jsonl" "$work/delivery.csv" --delivery \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/1be184a" --run-id "$id"
```

For replication, use the [disposable pair setup](Replication.md#reproduce) with `v0.3.0` and `1be184a` as the archived revisions. In its final command substitute `--prior "$work/1be184a" --current . --delivery --unpinned` for the older sources and CPU argument.
