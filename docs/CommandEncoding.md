# CPU and memory for encrypted commands

For a 116,680-byte command, the new writer used **44.19% less PHP CPU and 30.17% less peak heap** to pack the ciphertext. Creating a deferred event and reading its JSON used **79.74% less CPU and 49.91% less heap**. These measurements isolate two operations. Encryption, compression, Redis and the handler still account for most of the cost of running a job.

In the full Horizon test the eight large encrypted workloads used 1.11% less PHP CPU and ran 0.59% faster at the median than `e30e589`. Across all 24 workloads median throughput **fell 0.96%**. Only seven workloads were faster. The change does not reduce Redis bytes or stored data. It targets PHP work and temporary buffers.

## What changed

[PackedCommand](../src/PackedCommand.php) used to recreate the whole encoded command to check that packing preserved every byte. The writer now checks the Base64 alphabet, length and padding of each layer. Strict decoding can silently ignore whitespace. The length check catches extra groups. If the decoded length leaves one or two bytes at the end, only those bytes are re-encoded and compared with the last four characters. This catches missing padding, whitespace in place of padding and noncanonical trailing bits. The writer also releases the outer JSON string before decoding the inner value. An unfamiliar envelope still uses the existing fallback.

[EventJson](../src/EventJson.php) uses the same check on large command strings. A slash would need JSON escaping, so those strings use the regular JSON encoder. For a valid, slash-free command the worker can copy the original bytes into the metadata. When a listener reads deferred JSON, the worker places the quotes in the small metadata string before inserting the command. This saves a second command-sized output buffer. The temporary decoded string is released before building the result. The application still sees the original ciphertext and Laravel still performs all encryption, authentication and decryption.

No new flag, job change or data migration is required. The existing [IQ3 packing](Encryption.md#pack-encrypted-commands) and [IQ4 metadata](Metadata.md) settings remain off by default. Enable those writers only after every reader supports their formats. The eager JSON improvement works independently of packing. The deferred path requires PHP 8.4+ and a listener that reads a [deferred payload](Worker.md).

The [packing tests](../tests/packed.php) compare the new check with a full round trip for all 256 byte values at each position of three inputs, covering zero, one and two padding bytes. The [event tests](../tests/events.php) compare regular and deferred payloads with PHP’s JSON output, including embedded whitespace, invalid UTF-8, slashes, numeric strings, duplicate command fields and mutable listener state.

## Isolated PHP costs

| Operation | Command bytes | PHP µs before → after | CPU change | Peak bytes before → after |
| --- | ---: | ---: | ---: | ---: |
| Pack | 3,812 | 1.68 → 1.29 | −23.40% | 10,664 → 7,376 |
| Pack | 116,680 | 34.60 → 19.31 | −44.19% | 299,432 → 209,104 |
| Pack | 1,864,308 | 1,117.38 → 588.62 | −47.32% | 4,669,864 → 3,268,816 |
| Pack | 7,456,712 | 4,788.69 → 2,428.12 | −49.29% | 18,678,256 → 13,074,688 |
| Eager JSON | 116,680 | 40.99 → 14.35 | −65.01% | 119,632 → 119,632 |
| Capture and read JSON | 116,680 | 71.97 → 14.58 | −79.74% | 237,792 → 119,104 |
| Capture and read JSON | 1,864,308 | 1,369.31 → 224.88 | −83.58% | 3,735,776 → 1,868,096 |
| Capture and read JSON | 7,456,712 | 5,603.56 → 1,785.06 | −68.14% | 14,942,480 → 7,471,448 |

The JSON rows above use slash-free Base64. An input with a slash at the end must go through ordinary JSON escaping. For 1,864,308 bytes that increased snapshot CPU by 6.29% against the previous build. An initial experiment changing the Base64 decoder alone showed little improvement in packing. The larger gain came from removing the full re-encoding step.

## Complete jobs with Horizon

Both newer builds used inline push, compact metadata, packing and eager events. The v0.3.0 baseline used its standard writer. All three used compact Horizon storage, encrypted compression and Zstd level 3 with a 1,024-byte threshold. The small input stayed uncompressed.

### Compared with e30e589

| Jobs | Cases | Jobs/s | PHP CPU | Redis CPU | Enqueue PHP CPU | Worker PHP CPU | Dashboard read PHP CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 24 | −0.96% | +0.31% | +1.06% | −0.47% | +0.13% | −0.33% |
| Encrypted | 12 | −0.75% | −0.06% | +2.12% | −0.70% | −0.32% | −0.30% |
| Encrypted 64 KiB | 8 | +0.59% | −1.11% | −0.24% | −0.99% | −0.88% | −1.03% |
| Plain 64 KiB | 8 | −3.61% | +3.13% | +1.24% | +1.75% | +3.17% | −0.07% |
| No tags | 8 | −2.24% | +1.14% | +1.78% | −1.04% | −0.39% | +1.05% |
| Unmonitored tag | 12 | −0.84% | +0.53% | +2.07% | +0.62% | +0.84% | −0.51% |
| Monitored tag | 4 | −0.12% | −1.18% | −1.59% | −1.57% | +0.13% | −1.34% |

Throughput varied from −16.79% to +4.76%. Both extremes were plain jobs that bypass the new Base64 checks. Treat small changes in the full benchmark as inconclusive. Median peak heap, queued key memory, retained key memory and traffic changed by less than 0.01% across all 24 cases.

### Cumulative results versus v0.3.0

| Jobs | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Traffic | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | +24.90% | −17.00% | −28.03% | −20.40% | −50.03% | −22.80% | −17.41% |
| Encrypted | +22.57% | −13.33% | −29.73% | −27.39% | −56.44% | −39.91% | −38.35% |
| Plain | +38.93% | −22.64% | −27.69% | −19.54% | −28.09% | −1.64% | −1.14% |
| No tags | +20.54% | −13.72% | −22.98% | −12.23% | −47.44% | −23.18% | −17.41% |
| Unmonitored tag | +29.42% | −19.78% | −30.29% | −19.54% | −50.03% | −14.43% | −12.09% |
| Monitored tag | +31.84% | −20.95% | −33.43% | −26.07% | −48.21% | −21.59% | −20.58% |
| Delayed | +34.25% | −22.81% | −31.80% | −21.71% | −39.51% | −25.30% | −25.04% |

All 24 workloads were faster than v0.3.0, ranging from +13.27% to +49.56%. Including the dashboard read in the throughput calculation gave a median gain of 21.14%. Redis traffic fell 20.66–68.22%. Neither the 90% traffic target nor the 99.99% improvements were reached across these workloads.

## Laravel listeners

When both Laravel dispatch listeners read the raw JSON of an encrypted job, the producer used **4.39% less PHP CPU** with deferred dispatch on. All four matched cases in this group finished faster, with median enqueue time down 4.12%. The whole enqueue phase still reached the same peak heap. The temporary savings in the event encoder occur outside its highest allocation.

The separate [listener test](../benchmarks/dispatch-listeners.php) measured 3,584 pushes on each of [the previous build](../results/command-listeners-previous.csv) and [this build](../results/command-listeners-candidate.csv). It tested both clients and 64 KiB and 256 KiB repetitive fields, with eight trials per case. The worker drained the jobs and checked the handler and Horizon counters outside the timed push. Both versions used deferred Horizon events, inline metrics, inline push, IQ4 and packing. The only setting varied within each pair of listener scenarios was Laravel's deferred dispatch option. The percentages compare builds with the same setting.

| Job | Listener reads | Deferred dispatch | Enqueue time | PHP CPU |
| --- | --- | --- | ---: | ---: |
| Encrypted | Full JSON | On | −4.12% | −4.39% |
| Encrypted | Full JSON | Off | −2.18% | −2.32% |
| Encrypted | Metadata | On | −1.25% | −1.11% |
| Encrypted | Metadata | Off | −2.09% | −1.49% |
| Plain | Full JSON | On | +3.29% | +1.62% |
| Plain | Full JSON | Off | +3.36% | +1.91% |
| Plain | Metadata | On | −3.75% | −0.80% |
| Plain | Metadata | Off | −1.71% | +0.93% |

## Compatibility checks

The local suites passed on Laravel 12.78 and 13.48 with PhpRedis and Predis. Laravel 13.48 passed the three-primary Cluster tests, including migration and dashboard history. Separate producer and consumer processes checked encrypted jobs in both directions with v0.3.0 using compatible formats and with `e30e589` using packed IQ4. The runs covered missing decoders, release and retry, concurrent consumers, stale leases and legacy JSON. PHP 8.3 and 8.4 were not run locally. The PHP 8.4 installation was missing `libnetsnmp.40.dylib`.

## How the measurements were collected

The [queue benchmark](../benchmarks/command-encoding.py) ran 24 workloads on each of three builds in three rotating orders, with 60 jobs per sample. The [216 raw samples](../results/command-encoding.jsonl) cover 12,960 jobs. The [summary](../results/command-encoding.csv) records the median of each metric for each workload and build. The tables above give equal weight to each workload and report the median of their percentage changes. Negative CPU, heap and traffic changes mean savings. Jobs/s measures sequential enqueue and drain. Redis bytes include requests and responses for a full dashboard read per job, in pages of 25, 25 and 10. Read CPU is separate from enqueue and drain CPU. Peak PHP heap is the larger incremental peak during enqueue or drain. Redis storage uses the measured sizes of the keys, including history.

The cases combine PhpRedis and Predis with plain and `ShouldBeEncrypted` jobs. Each combination ran the same six inputs. They included a 256 B tagless job, a 4 KiB job with an unmonitored tag, 64 KiB catalog jobs with no tag or a monitored tag and immediate and delayed 64 KiB mixed jobs with an unmonitored tag. Delayed jobs were due immediately. The harness checks the job contents, delivery, attempts, both Horizon counters, monitored jobs, stored frame versions, dashboard records and event order.

The [isolated PHP measurements](../results/encoding-cost.csv) use the [same synthetic commands](../benchmarks/command-encoding.php) for both builds. Each result is the median of eight trials in alternating order. The script checks exact output before and after timing, with no Redis connection, encryption or Laravel work. The snapshot measurement includes capture and one read. Applications that never read deferred JSON skip this work. The plain and slash-bearing inputs exercise the ordinary JSON path.

The runs used PHP 8.5.13, Laravel 13.48, Horizon 5.52, PhpRedis 6.3, Predis 3.8.2 and Redis 8.2.3 on macOS loopback. PHP heap excludes native allocations and unused allocator pages. Network counts exclude TLS, TCP headers and replication. Timing on a shared host can vary substantially. Measure representative workloads before using these figures to size a worker pool.

## Reproduce

Replay the recorded queue results offline with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/command-encoding.py results/command-encoding.jsonl "$work/commands.csv"
cmp results/command-encoding.csv "$work/commands.csv"
for version in previous candidate; do
    python3 benchmarks/dispatch-listeners.py "results/command-listeners-$version.jsonl" "$work/$version.csv"
    cmp "results/command-listeners-$version.csv" "$work/$version.csv"
done
```

For fresh measurements, run from the package root with the matching Git history. Set `stock` to the [locked Horizon checkout](../TESTING.md#prepare-the-test-app) and use PHP 8.4+ for deferred snapshots.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 e30e589; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
(
    echo 'version,trial,case,command_B,iterations,cpu_us,peak_B'
    for i in {1..8}; do
        versions=(previous candidate)
        if (( i % 2 == 0 )); then versions=(candidate previous); fi
        for version in "${versions[@]}"; do
            src=.
            if [ "$version" = previous ]; then src="$work/e30e589"; fi
            php -d opcache.enable_cli=0 -d memory_limit=512M benchmarks/command-encoding.php "$src" "$version" "$i"
        done
    done
) > "$work/encoding-cost.csv"
```

**Use only a dedicated disposable Redis instance.** The live test clears database 0 and the script cache on 127.0.0.1 port 16386. Point `jobs_socket` at that instance’s private Unix socket to identify it.

```bash
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/command-encoding.py "$work/live.jsonl" "$work/live.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/e30e589" --run-id "$id"
```

The separate listener test needs a disposable instance on port 16382. Copy the fixture alongside the older source so only the loaded driver changes. Run the two builds in opposite orders on each client.

```bash
mkdir -p "$work/e30e589/benchmarks"
cp benchmarks/{dispatch-listeners,RedisMeter}.php "$work/e30e589/benchmarks/"
for client in phpredis predis; do
    versions=(previous candidate)
    if [ "$client" = predis ]; then versions=(candidate previous); fi
    for version in "${versions[@]}"; do
        src=.
        if [ "$version" = previous ]; then src="$work/e30e589"; fi
        REDIS_PORT=16382 REDIS_CLIENT="$client" php -d opcache.enable_cli=0 \
            "$src/benchmarks/dispatch-listeners.php" "$stock" > "$work/$version-$client.jsonl"
    done
done
for version in previous candidate; do
    cat "$work/$version-phpredis.jsonl" "$work/$version-predis.jsonl" > "$work/listeners-$version.jsonl"
    python3 benchmarks/dispatch-listeners.py "$work/listeners-$version.jsonl" "$work/listeners-$version.csv"
done
```
