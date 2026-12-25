# Concurrent delivery and worker recovery

On v0.3.0, two producers and four consumers processed **40,000 jobs per Redis client** with compact Horizon storage, Zstd level 3, mirrored bodies and completion receipts enabled. Each run included 20,000 jobs implementing Laravel’s `ShouldBeEncrypted`, 8,000 releases, 2,352 delayed dispatches and one worker killed immediately after reservation. The encrypted job class only adds Laravel’s marker interface. The same handler checks every byte of the original synthetic product data.

Both runs finished with **zero missing or duplicate recorded effects**. Every job UUID matched its producer record. All 80,000 Horizon records had the expected status, attempt count, compression format and UUID. No live queue keys, quarantine entries, outstanding receipts or active worker timers remained. The expired reservation was recovered after the four-second test lease. The crash happened before the handler ran. A crash after committing an external effect can still repeat that effect on redelivery.

| Client | Elapsed | Jobs/s | Producer + worker CPU | Worker RSS at exit | Sampled Redis peak increase |
| --- | ---: | ---: | ---: | ---: | ---: |
| [PhpRedis](../results/soak-phpredis.json) | 27.2 s | 1,472 | 55.3 s | 41.1–41.7 MiB | 78.0 MiB |
| [Predis](../results/soak-predis.json) | 94.5 s | 423 | 169.2 s | 41.3–43.3 MiB | 83.1 MiB |

The workers used 2.5–5.1 MiB more resident memory at exit than after 200 attempts. Most of the increase occurred before 5,000 attempts. These short runs cannot establish long-term memory stability. The JSON files include per-process samples. Redis memory includes the delivery ledgers and retained dashboard history. Average stored dashboard payloads were 1,161 bytes for encrypted jobs and 489 bytes for ordinary jobs.

Each client ran once on shared hardware with standalone loopback Redis. Timing includes the crash, dispatch, application-level audit writes, retries, delivery and worker shutdown. It excludes setup and the final full history audit. CPU sums user and system time for the two producers and four consumers. Results are workload checks. Do not infer a production throughput limit or a client speed ratio from them.

For the [post-v0.3.0 runs](Validation.md#performance-changes-after-v030), use 10,000 jobs per client. First run with `SOAK_REUSE_PENDING` unset, then repeat with `export SOAK_REUSE_PENDING=1`. The second run keeps mirrored bodies, disables dashboard receipts and checks that the pending record is available for reuse for every test frame of at least 512 bytes. Use separate output files.

## Delivery with encrypted packing enabled

Four more runs processed 10,000 jobs each, half encrypted. Each included 2,000 releases, 588 delayed jobs and a worker killed after reservation, before running the handler. The tests checked all 40,000 dashboard entries and found no missing or duplicate recorded effects or remaining live queue keys. Average stored encrypted dashboard payload size was about 1 KiB. CPU placement varied between runs. Use these for correctness checks only.

| Mirrored bodies | Completion receipts | Pending payload reuse | Raw results |
| --- | --- | --- | --- |
| On | On | Off | [PhpRedis](../results/packed-delivery-0-phpredis.json) · [Predis](../results/packed-delivery-0-predis.json) |
| On | Off | On | [PhpRedis](../results/packed-delivery-1-phpredis.json) · [Predis](../results/packed-delivery-1-predis.json) |

Use the setup below with `SOAK_PACK_ENCRYPTED=1` and `SOAK_REUSE_PENDING=0` or `1` in the PHP environment. Set the job count to 10000.

## Large jobs with deferred events

Two producers and four consumers handled 5,000 jobs on [PhpRedis](../results/events-delivery-phpredis.json) and 5,000 on [Predis](../results/events-delivery-predis.json). Each run included 2,500 encrypted jobs, 1,000 releases, 294 delays and a worker killed after reservation. Across the two runs all 10,000 UUIDs and completed Horizon records matched. There were no missing or duplicate recorded effects, outstanding receipts, orphan queue keys or worker timers. This covers a crash before the handler starts.

Use the setup below with `SOAK_LAZY_EVENTS=1`, `SOAK_PACK_ENCRYPTED=1`, `SOAK_REUSE_PENDING=0` and a job count of 5000. This increases the minimum row count to 320 so both plain and encrypted job commands exceed 16 KiB. Both runs used a single logical CPU, Zstd level 3, body mirroring and receipts. Use the [controlled comparisons](Worker.md) for performance estimates.

## Reproduce

Use the [test environment](../TESTING.md), Linux with pcntl and POSIX, and an isolated standalone Redis instance on 127.0.0.1 port 16381. PhpRedis is required for Zstd and memory sampling with either client. Unset `REDIS_URL` and start in the package checkout.

```sh
for client in phpredis predis; do
    SOAK_REDIS_PORT=16381 REDIS_CLIENT="$client" php -d memory_limit=512M \
        benchmarks/soak.php /path/to/horizon 40000
done
```

The [harness](../benchmarks/soak.php) forks before connecting to Redis. Its disposable probe process sends itself SIGKILL after reserving a job. Other workers call Laravel’s worker processing method directly. The script uses fresh random prefixes and removes only its own keys after the audit. No Redis database flush is needed.
