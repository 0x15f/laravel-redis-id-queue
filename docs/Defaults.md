# Store one copy of a job ID with IQ5

Laravel usually puts the same UUID in two fields and uses the same handler and flags on every job. IQ5 stores that UUID once, leaves out those fixed values and rebuilds the original array in order. The queue and Horizon still have independent copies. No job class, encryption key or Redis configuration change is required.

## Rollout

**Deploy readers first.** IQ5 writes are off by default. Run `php artisan id-queue:check redis` for each connection, substituting the connection name. Verify that `readable_frame_versions` includes 5 on every worker, web server, dashboard, scheduler and recovery host. Check the required codecs as well. Older workers can quarantine an unknown version and older dashboards can fail to show it.

Set `ID_QUEUE_COMPACT_DEFAULTS=true` on a small group of producers running the [automatic rollout](../README.md). For a manually configured driver use the boolean `'compact_defaults' => true` on the queue connection. Refresh cached configuration and restart long-running processes. Watch queue latency, CPU, quarantine, retained memory and actual cross-zone bytes. An encoded job can drop below the 512-byte [pending reuse threshold](../OPERATIONS.md#reuse-a-pending-horizon-payload), which can mean sending a second copy. The comparison below used inline push.

To roll back, turn off IQ5 writes, rebuild cached configuration and restart producers. Leave IQ5 readers installed until queued, delayed, reserved, mirrored and quarantined jobs, receipts and retained Horizon history are gone or have been processed. Account for backups you might restore. Turning off the flag never rewrites existing records.

## Which jobs qualify?

The [encoder](../src/Metadata.php) checks the full ordered Laravel 12 or 13 field list, including the three keys in `data`. The ID must equal the 36-byte UUID. The handler must be `Illuminate\Queue\CallQueuedHandler@call`, attempts must be integer zero and `failOnTimeout` must be false. The newer layout also requires false for `countCrashesAsExceptions` and `deleteWhenMissingModels`. Horizon jobs must have type `job` and `silenced` set to false. Tags, display names, retry settings, timestamps, delays, batch IDs and commands keep their original values.

A different default, additional fields, a context hook or a different key order can disqualify a job. With [IQ4](Metadata.md) also enabled, the encoder tries IQ4 next. Otherwise it uses the ordinary IQ1–3 formats. Arrays containing PHP references bypass both layouts. The reader accepts IQ1–5 regardless of the two writer flags. The [encrypted command settings](Encryption.md) still control compression, exclusions and binary packing.

The frame retains the original serialized length at byte offset four. The 32 MiB limit, plain compression threshold and delayed migration budget use that length. The low two bits of the mode byte identify the command format, bit 2 indicates Horizon and bit 3 selects the Laravel 12 shape. The checksum covers the version, codec, length, mode and uncompressed stored values. It detects accidental corruption. Use trusted Redis storage.

## Compared with IQ4

IQ5 saved about 161 bytes per encrypted frame. For the 256 B jobs, median frame size fell 19.35% across plain and encrypted cases. The same change saved 0.43% on the 64 KiB mixed cases. Every workload moved fewer bytes, with total traffic falling 0.34% to 9.97% versus [the previous build](InlineAck.md) (`bb40a01`).

| Cases | Jobs/s | PHP CPU | Redis CPU | PHP heap | Total traffic | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 32 | +0.77% | +1.24% | −1.17% | −0.49% | −6.55% | −10.36% | −7.59% |
| Encrypted | −2.01% | +1.64% | +0.65% | −0.44% | −6.80% | −14.72% | −11.49% |
| Plain | +3.28% | −0.47% | −1.80% | −0.60% | −3.71% | −0.04% | −0.03% |
| No tags | +7.19% | −4.30% | −3.60% | −0.50% | −7.81% | −11.09% | −7.98% |
| Tagged, empty watch list | −2.01% | +1.24% | +0.73% | −0.49% | −5.13% | −5.64% | −4.25% |
| Monitored | −6.73% | +5.23% | +5.34% | −0.49% | −7.38% | −10.69% | −7.46% |
| 256 B | +7.69% | −5.79% | −2.62% | −0.72% | −9.16% | −10.84% | −7.69% |
| 4 KiB | −5.30% | +4.23% | +4.88% | −0.37% | −5.04% | −9.53% | −7.67% |
| 64 KiB mixed | +7.86% | −3.68% | −10.28% | −0.02% | −0.42% | −0.52% | −0.51% |
| Immediately due | −5.05% | +1.68% | +1.93% | −1.01% | −5.38% | −9.62% | −7.80% |

Use the traffic and memory figures to judge this option. **Throughput improved in 16 of 32 cases.** The measured changes ranged from −27.52% to +48.18%. The largest slowdown was on monitored plain 4 KiB jobs with Predis. The variation between batches on this host was substantial. For example, the third rotation of 64 KiB jobs included a candidate batch lasting over a second. No samples were discarded. The smaller codec test below isolates PHP work from that variability. A smaller frame can still land in the same Redis allocation class.

## Compared with v0.3.0

The following numbers include the earlier worker and writer changes. Throughput improved in all 32 cases. Ten cases exceeded +99.99%, with a median gain across all cases of 68.13%, 31.86 percentage points below the target. Total traffic savings ranged from 25.53% to 72.84%. The median missed 90% by 36.33 points. CPU and memory reductions also fell short of 99.99%.

| Cases | Jobs/s | PHP CPU | Redis CPU | PHP heap | Total traffic | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 32 | +68.13% | −23.79% | −51.49% | −4.44% | −53.67% | −35.95% | −28.10% |
| Encrypted | +57.66% | −19.72% | −50.73% | −4.44% | −58.05% | −41.82% | −35.50% |
| Plain | +94.73% | −33.15% | −53.57% | −4.38% | −40.31% | −0.78% | −0.04% |
| No tags | +45.92% | −15.34% | −40.40% | −2.84% | −57.27% | −31.78% | −24.07% |
| Tagged, empty watch list | +74.15% | −25.82% | −55.21% | −7.13% | −53.55% | −38.77% | −30.78% |
| Monitored | +95.50% | −32.14% | −53.61% | −2.79% | −58.30% | −38.38% | −29.45% |
| 256 B | +81.60% | −30.16% | −50.55% | −2.80% | −58.68% | −35.95% | −28.10% |
| 4 KiB | +62.07% | −23.42% | −51.82% | −4.44% | −55.18% | −21.23% | −17.63% |
| 64 KiB mixed | +59.07% | −22.06% | −52.67% | −26.36% | −43.61% | −25.60% | −25.35% |
| Immediately due | +75.74% | −27.86% | −55.80% | −14.72% | −54.57% | −21.37% | −17.90% |

Across all batches, the three builds transferred 279,107,704 bytes on v0.3.0, 134,454,137 on IQ4 and 129,886,101 on IQ5. Summing the bytes gives larger payloads more weight. Under this measure, IQ5 saved 53.46% compared with v0.3.0 and 3.40% compared with IQ4.

## PHP work per frame

The [codec benchmark](../benchmarks/defaults-codec.php) alternated IQ4 and IQ5 in the same process on the new build, without Redis. It measured PHP user plus system CPU and incremental PHP peak bytes separately for encoding and decoding. Each row compares medians from twelve trials per mode on eight rotating inputs. Both versions used the same source payloads, CBC encryption for encrypted cases, packed commands, Zstd level 3 and a 1 KiB threshold. Each trial made 1,024 calls at 256 B, 256 at 4 KiB or 32 at 64 KiB.

| Field | Command | Encode CPU | Decode CPU | Encode peak | Decode peak |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 B catalog | Plain | −4.50% | −16.88% | −6.31% | −6.01% |
| 256 B catalog | Encrypted | −4.79% | −11.68% | −4.15% | −5.71% |
| 4 KiB catalog | Plain | −2.13% | −4.75% | unchanged | −2.68% |
| 4 KiB catalog | Encrypted | −2.54% | −0.61% | unchanged | −0.53% |
| 64 KiB mixed | Plain | +0.65% | −0.65% | unchanged | unchanged |
| 64 KiB mixed | Encrypted | +0.43% | +0.23% | unchanged | −0.05% |

The [isolated run](../results/defaults-codec.csv) took place after the integration tests. A [first run](../results/defaults-codec-concurrent.csv) during integration testing also showed lower CPU for the two smaller sizes and little change at 64 KiB. Each file includes 125,952 operations. Codec costs are only one part of the full application measurements above.

## Compatibility checks

On PHP 8.5, both Laravel 12.78 and 13.48 passed the standalone suite with PhpRedis and Predis. The [cross-version probe](../tests/counter-interop.php) wrote packed IQ5 jobs with Laravel 12 and consumed them with Laravel 13, then reversed the roles, with the writer flag off for both readers. The probe checked immediate jobs, delayed migration, release, redelivery, attempts and Horizon completion. Separate mixed-version tests with v0.3.0 and `bb40a01` used only their supported formats.

The [encrypted integration tests](../tests/transparent.php) exercise rolling writer changes, old JSON jobs, custom display names, key rotation, missing keys, context hooks, mirror recovery, Laravel retries, receipts and dashboard reads. The [three-primary Cluster test](../tests/cluster.php) on Laravel 13 checked encrypted IQ5 bodies with compression on, off and excluded, including recovery from a missing primary copy. The full suite also covered concurrent delivery, pressure and missing codecs. Production traffic, PHP 8.3 and 8.4, and replica failover were outside this run.

## Method

The [live fixture](../benchmarks/defaults.py) used PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2 on macOS loopback. The [raw data](../results/defaults.jsonl) contain 540 batches of 60 jobs, 10,800 jobs per build. For each client and encryption setting, we tested immediate 256 B and 4 KiB catalog fields with no tags, one unmonitored tag or a monitored tag. Two additional unmonitored cases used an immediately due 4 KiB field and a 64 KiB mixed field. All six build orders ran on the smaller inputs. The large input used three rotations.

All builds used Zstd level 3, a 1 KiB threshold, encrypted compression and compact Horizon storage. Both newer builds enabled IQ4 metadata, encrypted packing, inline push, inline metrics and inline acknowledgement. Only the candidate enabled IQ5. Every measured queue frame had to match its dashboard copy. Checks covered the expected version and mode, command hashes, settings, delivery, monitoring indexes, metrics and worker scripts.

The [CSV](../results/defaults.csv) reports medians for each case and build. Each comparison takes the percentage change between those medians, then the median across equally weighted cases. Small CPU and timing differences can reflect local load. Jobs/s and CPU cover enqueue and drain. PHP heap is the higher incremental peak during those two phases, excluding RSS and native allocations. Redis key memory includes queue and dashboard keys before and after drain. Traffic includes a full dashboard read for each job in pages of 25, 25 and 10. It excludes TLS, TCP headers and replication. The savings on a production link depend on the payload mix, placement of the readers and frequency of dashboard reads.

## Reproduce

Rebuild the table offline from the package root with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/defaults.py results/defaults.jsonl "$work/defaults.csv"
cmp results/defaults.csv "$work/defaults.csv"
```

For a new run, use a checkout with Git history. Point `stock` at the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and `jobs_socket` at a disposable loopback Redis server’s private socket. **The live run clears database 0 and the script cache on port 16386. Use a dedicated instance with no other clients.**

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 bb40a01; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/defaults.py "$work/live.jsonl" "$work/live.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/bb40a01" --run-id "$id"
```

For the codec test use the same Horizon checkout. Divide `cpu_us` by `count` for CPU per call, then compare medians within each phase, size and encryption setting.

```bash
php -d opcache.enable_cli=0 benchmarks/defaults-codec.php "$stock" > "$work/codec.csv"
```
