# Reduce memory when Horizon moves large jobs

On PHP 8.4 and later, `ID_QUEUE_LAZY_EVENTS=true` lets Horizon listeners read IDs, names, attempts and tags without building a JSON string for the entire job. The largest improvement came when one poll moved **100 delayed jobs**. With 64 KiB mixed fields on each job, median worker peak allocation fell **44.9%** and throughput rose **14.0%** compared with `7ac7e03`. The four comparisons cover two clients and both plain and encrypted jobs.

## When to use it

Enable this for connections carrying large commands if listeners mostly read metadata. The option is **off by default**. On a manually configured `horizon-id` connection set `'lazy_events' => true`. With a published configuration, add the new setting from [the package configuration](../config/id-queue.php). Rebuild cached configuration, restart workers and producers and run `php artisan id-queue:check redis --queue=orders` with your connection and queue. Set the flag back to false and repeat the refresh to roll back. This setting changes no Redis keys, bytes or job classes. IQ3 is independent and has a [reader-first rollout](Encryption.md#deploy-readers-first).

The driver snapshots event metadata immediately. PHP creates the original Horizon payload class with its `value` property deferred. Accessing `$event->payload->value` builds and caches the original JSON. This includes pending, pushed, migrated, reserved, released and deleted events. Explicit calls to `getReservedJob()` still return the attempt-adjusted JSON. Commands shorter than 16 KiB, ambiguous metadata, PHP 8.3 and legacy writes keep eager encoding. Laravel queueing events are unchanged.

**Keep this off** when listeners routinely read the full JSON, serialize all events or depend on the result of casting an object to an array. Casting a PHP lazy object to an array can omit `value` before initialization. Cloning or serializing it can trigger the work. Reading raw JSON can temporarily allocate both an encoded command and the complete event string. Watch memory during migration and retries, including any logging, debugging or tracing that consumes events.

## Listener cost

This isolated [test](../benchmarks/event-listener.php) compares eager → deferred settings on a single synthetic event. Metadata reads use just IDs and tags. Raw reads also verify every byte of `value`. Each cell is a median over eight alternating batches after warm-up. The test reuses an ASCII command with slashes. It excludes Redis, job execution, framework dispatch, encryption and compression. The same input string can benefit from cached UTF-8 validation. [Raw batches](../results/event-listener.csv) include iteration counts.

| Command | Listener | PHP µs | Peak KiB |
| ---: | --- | ---: | ---: |
| 4 KiB | Metadata | 4.94 → 5.34 | 8.23 → 8.23 |
| 4 KiB | Raw JSON | 6.60 → 6.73 | 8.23 → 8.23 |
| 16 KiB | Metadata | 16.98 → 2.77 | 20.23 → 2.57 |
| 16 KiB | Raw JSON | 12.00 → 16.71 | 20.23 → 41.06 |
| 64 KiB | Metadata | 47.07 → 1.77 | 76.23 → 2.57 |
| 64 KiB | Raw JSON | 50.90 → 53.85 | 76.23 → 153.06 |
| 1,024 KiB | Metadata | 746.25 → 4.69 | 1,156.23 → 2.57 |
| 1,024 KiB | Raw JSON | 937.12 → 1,650.00 | 1,156.23 → 2,313.06 |

## Immediate jobs

The 43,200-job comparison kept encrypted compression enabled with Zstd level 3 and IQ3 packing off. Relative to v0.3.0, median throughput rose 20.8%, PHP CPU fell 19.0%, Redis CPU fell 8.2%, incremental peak heap across queue phases fell 19.3% and total protocol traffic fell 5.1%. This includes the earlier driver changes.

Against `7ac7e03`, throughput increased in 12 of 16 cases. The median change was +2.3%, ranging from −6.6% to +16.7%. Median PHP CPU fell 3.1%, Redis CPU rose 0.1%, and traffic and overall peak allocation were essentially unchanged. All eight 64 KiB cases had higher throughput. The numbers below show **7ac7e03 → candidate**. Each column compares medians. Worker peak measures extra PHP heap during processing. The larger of enqueue and worker peaks can stay flat when dispatch dominates.

| Client | Workload | Job | Jobs/s | PHP µs/job | Redis µs/job | Worker peak KiB | Traffic KiB/job |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | 256 B catalog | Plain | 2,065.4 → 1,929.3 | 303.7 → 325.0 | 181.8 → 195.3 | 20.0 → 20.0 | 6.7 → 6.7 |
| PhpRedis | 256 B catalog | Encrypted | 1,782.5 → 1,748.1 | 358.9 → 368.4 | 204.3 → 205.0 | 21.3 → 21.3 | 8.4 → 8.4 |
| PhpRedis | 4 KiB catalog | Plain | 1,320.8 → 1,328.1 | 497.7 → 496.9 | 261.5 → 257.7 | 41.6 → 41.6 | 7.8 → 7.8 |
| PhpRedis | 4 KiB catalog | Encrypted | 1,069.1 → 1,089.0 | 653.3 → 641.3 | 284.3 → 278.9 | 57.7 → 57.7 | 12.9 → 12.9 |
| PhpRedis | 64 KiB catalog | Plain | 911.7 → 1,063.7 | 785.7 → 647.7 | 312.5 → 293.7 | 229.6 → 177.4 | 34.5 → 34.5 |
| PhpRedis | 64 KiB catalog | Encrypted | 464.4 → 498.4 | 1,800.0 → 1,655.5 | 358.4 → 351.0 | 481.7 → 397.9 | 59.9 → 59.9 |
| PhpRedis | 64 KiB mixed | Plain | 709.3 → 776.2 | 1,014.6 → 888.4 | 397.6 → 399.4 | 225.6 → 217.4 | 126.1 → 126.1 |
| PhpRedis | 64 KiB mixed | Encrypted | 352.1 → 359.9 | 2,281.8 → 2,215.3 | 559.2 → 567.1 | 481.7 → 477.9 | 222.4 → 222.4 |
| Predis | 256 B catalog | Plain | 1,966.4 → 1,983.5 | 335.2 → 335.3 | 174.6 → 174.4 | 20.0 → 20.0 | 6.7 → 6.7 |
| Predis | 256 B catalog | Encrypted | 1,762.2 → 1,730.0 | 381.6 → 383.8 | 186.8 → 188.7 | 21.3 → 21.3 | 8.4 → 8.4 |
| Predis | 4 KiB catalog | Plain | 1,290.1 → 1,259.4 | 526.6 → 534.8 | 249.7 → 260.2 | 41.6 → 41.6 | 7.8 → 7.8 |
| Predis | 4 KiB catalog | Encrypted | 998.5 → 1,044.8 | 717.6 → 686.9 | 285.5 → 271.3 | 57.7 → 57.7 | 12.9 → 12.9 |
| Predis | 64 KiB catalog | Plain | 897.0 → 980.1 | 818.2 → 720.5 | 297.4 → 302.8 | 229.6 → 177.4 | 34.5 → 34.5 |
| Predis | 64 KiB catalog | Encrypted | 444.0 → 471.4 | 1,898.1 → 1,759.5 | 352.2 → 351.1 | 481.7 → 397.9 | 59.9 → 59.9 |
| Predis | 64 KiB mixed | Plain | 660.8 → 725.0 | 1,097.7 → 969.1 | 415.4 → 411.3 | 225.6 → 217.4 | 126.1 → 126.1 |
| Predis | 64 KiB mixed | Encrypted | 363.3 → 372.0 | 2,235.8 → 2,160.8 | 518.9 → 525.7 | 481.7 → 477.9 | 222.4 → 222.4 |

[PhpRedis data](../results/events-phpredis.jsonl) · [PhpRedis medians](../results/events-phpredis.csv) · [Predis data](../results/events-predis.jsonl) · [Predis medians](../results/events-predis.csv)

## Delays and retries

The additional [21,600 jobs](../results/events-due.jsonl) made 28,800 processing attempts. Every field was 64 KiB mixed data. Single and batch jobs used immediate delayed dispatch with migration limits of 1 and 100. Retry jobs released themselves once. The harness verified the migration and reservation order for each UUID. [Paired changes](../results/events-due.csv) compare the same client, input and repetition, then take the median for each case. Across the 12 cases, median throughput rose 32.1% and worker peak heap fell 42.9% against v0.3.0. Relative to `7ac7e03`, throughput rose 8.9% and PHP CPU fell 11.5%. Redis CPU and traffic were almost unchanged. Encrypted retries on PhpRedis slowed by 0.5%.

| Client | Workload | Job | Jobs/s | PHP µs/job | Redis µs/job | Worker peak KiB | Traffic KiB/job |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | Single | Plain | 519.1 → 605.8 | 1,338.9 → 1,111.4 | 570.3 → 542.5 | 252.7 → 245.4 | 126.8 → 126.8 |
| PhpRedis | Single | Encrypted | 276.1 → 281.6 | 2,850.3 → 2,781.5 | 731.2 → 773.3 | 508.8 → 505.9 | 223.3 → 223.3 |
| PhpRedis | Batch | Plain | 540.6 → 661.6 | 1,327.3 → 1,048.6 | 529.8 → 465.0 | 4,519.3 → 2,395.9 | 156.7 → 156.7 |
| PhpRedis | Batch | Encrypted | 289.6 → 319.1 | 2,797.7 → 2,517.1 | 656.9 → 620.5 | 4,283.9 → 2,447.2 | 277.1 → 277.1 |
| PhpRedis | Retry | Plain | 412.8 → 446.7 | 1,690.6 → 1,437.4 | 732.6 → 733.2 | 247.2 → 239.9 | 189.6 → 189.6 |
| PhpRedis | Retry | Encrypted | 210.0 → 211.2 | 3,820.1 → 3,748.3 | 945.2 → 987.8 | 503.3 → 500.4 | 334.3 → 334.3 |
| Predis | Single | Plain | 502.1 → 551.0 | 1,409.4 → 1,235.1 | 585.5 → 581.7 | 252.7 → 245.4 | 126.8 → 126.8 |
| Predis | Single | Encrypted | 269.2 → 290.7 | 2,963.9 → 2,718.7 | 739.6 → 718.1 | 508.8 → 505.9 | 223.3 → 223.3 |
| Predis | Batch | Plain | 573.6 → 645.1 | 1,273.0 → 1,080.0 | 474.6 → 473.2 | 4,519.3 → 2,395.9 | 156.7 → 156.7 |
| Predis | Batch | Encrypted | 278.0 → 308.2 | 2,906.1 → 2,610.9 | 689.5 → 620.8 | 4,283.9 → 2,447.2 | 277.1 → 277.1 |
| Predis | Retry | Plain | 399.4 → 431.0 | 1,777.1 → 1,575.7 | 725.7 → 745.3 | 247.2 → 239.9 | 189.6 → 189.6 |
| Predis | Retry | Encrypted | 209.1 → 211.0 | 3,868.2 → 3,795.9 | 915.9 → 944.4 | 503.3 → 500.4 | 334.3 → 334.3 |

## Scope and limits

All queue measurements used Laravel 13.48, Horizon 5.52, PHP 8.4.29 and Redis 8.12.2 with no monitored tags. Each comparison ran all six orders of the same three builds. The immediate test used 150 jobs per batch and delayed tests used 100. The summary gives cases equal weight. The candidate fingerprint is `565279d09457649024e385e6c466db27f8c90702328ed98816f429c6c5657d36`. Jobs/s and queue CPU cover enqueue and processing. Protocol bytes include one full dashboard read per job. The shared Boat host ran the comparisons on separate logical CPUs. These synthetic results exclude TLS, replication, network headers and real cross-zone latency. Variation between repetitions can outweigh small changes.

The [packed tests](WorkerPacked.md) add 27,000 encrypted jobs. The [large ciphertext measurements](PackedMemory.md) isolate the codec, and the [delivery test](Soak.md#large-jobs-with-deferred-events) covers another 10,000 jobs. These measurements fall short of 99.99% across workloads. Deferring local JSON leaves Redis traffic essentially unchanged and cannot eliminate the cost of transferring incompressible data.

## Reproduce

Use the [locked test checkout](../TESTING.md#prepare-the-test-app) on PHP 8.4+. Set `stock` to its absolute path, reserve disposable loopback ports 16385 and 16419, and choose available CPUs. The Python runners require Docker, GNU patch, taskset and Python 3.10+. Start at the package root with the two referenced commits available locally.

```bash
set -eu
work=$(mktemp -d)
mkdir "$work/base" "$work/previous"
git archive v0.3.0 src config VERSION | tar -x -C "$work/base"
git archive 7ac7e03 src config | tar -x -C "$work/previous"
for client in phpredis predis; do
    stem="$work/events-$client"
    python3 benchmarks/performance.py run "$stock" "$work/base" "$stem.jsonl" \
        --lazy-events --client "$client" --cpu 3 --previous "$work/previous" --reps 6
    python3 benchmarks/performance.py summarize "$stem.jsonl" "$stem.csv"
done
cp benchmarks/due.py "$work/"
patch --batch -p0 -d "$work" < benchmarks/events-due.patch
export PYTHONPATH="$PWD/benchmarks"
python3 "$work/due.py" "$work/due.jsonl" "$work/due.csv" --horizon "$stock" \
    --baseline "$work/base" --previous "$work/previous" --cpu 0
taskset -c 1 php benchmarks/event-listener.php "$stock" > "$work/listener.csv"
```

To rebuild the supplied tables offline, run the `summarize` command with `results/events-phpredis.jsonl` or `results/events-predis.jsonl` and a new output file. Run the patched `due.py` with `results/events-due.jsonl` and a new output file, omitting the options.
