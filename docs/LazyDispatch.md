# Defer Laravel dispatch payloads

For jobs with 64–256 KiB fields, deferring the raw Laravel event string **reduced median peak PHP heap during dispatch by 24.78%** against `70f8323`. The default writer used 6.60% less dispatch PHP CPU and pushed 3.97% more jobs per second. The heap savings disappeared when listeners read both payloads. Small jobs showed little change.

## Using the option

Set `ID_QUEUE_LAZY_DISPATCH=true` for connections managed by the rollout, or set `'lazy_dispatch' => true` on an individual `redis-id` or `horizon-id` connection. Refresh cached configuration and restart long-lived producers. Run `php artisan id-queue:check redis` with the actual connection name. The output's `lazy_dispatch` field reports whether the optimization is available on that connection. Each payload must still qualify.

Start with a producer that sends large jobs and has no Laravel queue event listeners, or only listeners reading metadata such as the connection, job, queue or delay. With Horizon, evaluate [lazy Horizon events](Worker.md) separately. The two switches control different strings. Turn off the Laravel switch and restart producers to roll back. No job changes, migration or reader upgrade are needed for this option.

**Keep the switch off if a listener casts the event to an array.** Before the first payload read, PHP can omit the uninitialized property from an array cast. A listener reading `$event->payload` or calling `$event->payload()` receives the original string or decoded array. Cloning and serialization also initialize the string. Reading it routinely can increase CPU or heap usage. Listener code that retains event objects keeps their snapshots alive.

### Which jobs qualify

* The option is off by default. It requires PHP 8.4+ and the tested Laravel implementations of `JobQueueing` and `JobQueued`. [DispatchEvents](../src/DispatchEvents.php) checks both files once per process. If either changes, the driver uses the normal events until the new implementation is verified.
* A plain or encrypted object job needs a command of at least 16 KiB. The threshold applies to the serialized or encrypted command before compression. Legacy writes, raw pushes, closures, ambiguous command slots, references, objects in metadata and hooks that require JSON normalization take the existing path.
* [The driver](../src/IdQueue.php) checks command UTF-8 and encodes the metadata before dispatch. Invalid input still fails before listeners or Redis receive the job. Both events retain their normal Laravel classes, properties and order. A shared snapshot holds the original command and metadata. Changing an event or the job object does not rewrite that snapshot.
* Laravel still controls transaction callbacks. When a push waits for commit, the driver materializes the snapshot at commit to recover the payload. Do not assume the same savings for jobs queued inside a transaction.
* Compression, encryption, Redis keys, lease handling, queue frames and retained dashboard data are unchanged. The Laravel switch alone is not expected to reduce cross-zone bandwidth.

## Dispatch compared with 70f8323

The [main run](../results/lazy-dispatch.csv) compares the same writer with and without deferred Laravel event strings. Both builds already deferred Horizon event JSON. The default writer used the existing frame format. IQ4 enabled compact metadata and encrypted packing. Positive percentages mean the metric increased. The five columns after the count cover dispatch alone.

| Writer and jobs | Faster pushes | Pushes/s | PHP CPU | Redis CPU | Push traffic | PHP peak | Total jobs/s | Total traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | 17/24 | +2.12% | −2.62% | −0.34% | ≈0% | −23.82% | +1.02% | ≈0% |
| Default, 256 B to 4 KiB | 3/8 | −0.34% | −0.33% | −0.11% | ≈0% | ≈0% | −0.51% | ≈0% |
| Default, 64–256 KiB | 14/16 | +3.97% | −6.60% | −0.34% | ≈0% | −24.78% | +1.47% | ≈0% |
| Default, large plain | 7/8 | +5.96% | −15.49% | +1.58% | ≈0% | −26.19% | +1.83% | ≈0% |
| Default, large encrypted | 7/8 | +2.12% | −2.53% | −0.97% | ≈0% | −23.82% | +1.02% | ≈0% |
| Default, large tagless | 7/8 | +3.87% | −6.60% | +0.08% | ≈0% | −25.28% | +1.71% | ≈0% |
| Default, large tags, none monitored | 4/4 | +5.72% | −6.57% | −1.49% | ≈0% | −24.49% | −0.10% | ≈0% |
| Default, monitored | 3/4 | +4.46% | −9.32% | +0.74% | ≈0% | −25.04% | +1.14% | ≈0% |
| IQ4, all | 19/24 | +2.48% | −2.25% | +0.13% | ≈0% | −23.82% | +1.58% | ≈0% |
| IQ4, 256 B to 4 KiB | 3/8 | −0.19% | ≈0% | +0.58% | ≈0% | ≈0% | +0.25% | ≈0% |
| IQ4, 64–256 KiB | 16/16 | +4.18% | −5.51% | −0.08% | ≈0% | −24.78% | +2.14% | ≈0% |
| IQ4, large plain | 8/8 | +12.05% | −16.07% | −0.79% | ≈0% | −26.19% | +4.45% | ≈0% |
| IQ4, large encrypted | 8/8 | +2.48% | −2.01% | +0.68% | ≈0% | −23.82% | +1.83% | ≈0% |
| IQ4, large tagless | 8/8 | +3.19% | −5.51% | +0.13% | ≈0% | −25.28% | +1.78% | ≈0% |
| IQ4, large tags, none monitored | 4/4 | +6.56% | −6.35% | −0.57% | ≈0% | −24.49% | +3.32% | ≈0% |
| IQ4, monitored | 4/4 | +11.73% | −12.30% | −3.71% | ≈0% | −25.04% | +12.40% | ≈0% |

Peak dispatch heap fell in all 16 large cases for each writer, by 23.79–26.24%. The large encrypted cases saved 23.82% at the median, but dispatch PHP CPU fell by only 2.53% with the default writer and 2.01% with IQ4. The producer still serializes, encrypts and compresses the command. The smaller cases did not qualify for deferred encoding.

End-to-end throughput improved in 14 of 24 default cases and 20 of 24 IQ4 cases. In the worst default case, a plain 64 KiB tagless job on PhpRedis, total throughput fell 11.77%. The slowest IQ4 change was −4.64% on a 256 B encrypted Predis job. The new option took the eager path for that job.

## Larger batches

The [15,000-job repeat](../results/lazy-dispatch-retest.csv) used 150 plain 64 KiB tagless jobs per batch instead of 30 on both clients. It also repeated the 256 B encrypted, unmonitored tagged Predis case with 300 jobs instead of 80. These results remain separate from the main medians.

| Client and field | Writer | Pushes/s | Push PHP CPU | Push PHP peak | Drain jobs/s | Total jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| phpredis 64 KiB plain | Default | +16.70% | −19.80% | −24.73% | −2.68% | +4.63% |
| predis 64 KiB plain | Default | +14.49% | −19.33% | −24.73% | −15.95% | −5.04% |
| predis 256 B encrypted | Default | +4.15% | −4.89% | ≈0% | −1.48% | +0.27% |
| phpredis 64 KiB plain | IQ4 | +13.21% | −19.12% | −24.73% | +2.34% | +4.02% |
| predis 64 KiB plain | IQ4 | +5.82% | −16.58% | −24.73% | +3.25% | +2.71% |
| predis 256 B encrypted | IQ4 | +0.72% | −1.26% | ≈0% | −0.50% | +0.33% |

The PhpRedis slowdown did not repeat. With the default writer, total throughput rose 4.63% there, but fell 5.04% in the Predis repeat. The latter dispatched 14.49% faster and drained 15.95% slower. No worker code changed. The experiment cannot attribute that variation to the producer change. Both clients again saw lower dispatch CPU and heap for large plain jobs. The 256 B IQ4 case was within 1% of its previous total throughput on repeat.

## Listeners that read the payload

The [listener comparison](../results/dispatch-listeners.csv) uses the same candidate with the Laravel option off and on. It includes 3,584 pushes of plain and encrypted jobs with repetitive fields. Both sides use compact history, IQ4, packing, lazy Horizon events, [inline push](InlinePush.md) and [inline metrics](InlineMetrics.md). Metadata listeners checked the job and connection on both Laravel events. Raw listeners also read and compared the payload strings. The harness checked handler and metric counts after each batch.

| Jobs | Listener | Off µs/job | On µs/job | PHP CPU | Redis CPU | PHP peak | Client traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 KiB plain | Metadata | 546.3 | 473.3 | −20.72% | −0.74% | −26.63% | ≈0% |
| 64 KiB plain | Raw | 530.5 | 501.6 | +0.13% | −1.56% | +0.22% | −0.04% |
| 256 KiB plain | Metadata | 1347.5 | 1019.8 | −27.91% | −3.66% | −27.10% | +0.01% |
| 256 KiB plain | Raw | 1361.4 | 1378.9 | +0.47% | +12.09% | +0.06% | +0.03% |
| 64 KiB encrypted | Metadata | 1840.5 | 1801.0 | −2.58% | +0.17% | −24.04% | −0.01% |
| 64 KiB encrypted | Raw | 1811.6 | 1875.5 | +3.49% | +2.15% | +0.13% | ≈0% |
| 256 KiB encrypted | Metadata | 6409.0 | 6217.4 | −2.89% | −2.23% | −24.43% | ≈0% |
| 256 KiB encrypted | Raw | 6408.8 | 6498.6 | +1.49% | −2.96% | +0.03% | −0.01% |

Times cover dispatch alone. Each client ran eight timed batches in alternating order per setting. Values average the two client medians before computing the percentage change. With raw listeners, both encrypted sizes cost more PHP CPU. Only the metadata cases saved heap. Inspect logging and tracing listeners before enabling this in a producer.

## Cumulative results against v0.3.0

These comparisons include earlier optimizations as well as deferred Laravel and Horizon event strings. [Inline push](InlinePush.md) and inline metrics were **off** for every main and repeat case. The workload mix includes more large jobs than the inline push study. Do not add the percentage changes from separate studies.

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued memory | Retained memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +23.40% | −17.86% | −14.38% | −38.01% | −4.61% | −0.19% | ≈0% |
| Default, 256 B to 4 KiB | +25.08% | −17.86% | −18.67% | −6.86% | −23.18% | −0.79% | +0.02% |
| Default, 64–256 KiB | +19.51% | −23.83% | −13.13% | −41.58% | −1.54% | −0.09% | ≈0% |
| Default, tagged, none monitored | +26.28% | −20.60% | −17.78% | −18.98% | −5.91% | −0.41% | +0.01% |
| Default, tagless | +18.53% | −15.95% | −12.05% | −38.63% | −2.65% | −0.29% | ≈0% |
| Default, monitored | +30.18% | −26.35% | −22.78% | −43.04% | −8.19% | −0.15% | +0.02% |
| Default, encrypted | +17.62% | −13.58% | −14.38% | −35.58% | −3.62% | −0.17% | ≈0% |
| IQ4, all | +22.50% | −15.55% | −18.26% | −39.61% | −37.93% | −28.18% | −23.05% |
| IQ4, 256 B to 4 KiB | +20.93% | −15.50% | −16.23% | −10.35% | −44.86% | −28.18% | −23.05% |
| IQ4, 64–256 KiB | +22.87% | −23.26% | −19.43% | −41.58% | −32.77% | −21.55% | −20.44% |
| IQ4, tagged, none monitored | +24.83% | −17.92% | −20.16% | −23.39% | −36.02% | −31.88% | −24.89% |
| IQ4, tagless | +20.93% | −15.52% | −14.42% | −40.23% | −37.93% | −15.22% | −13.00% |
| IQ4, monitored | +32.19% | −26.69% | −24.19% | −43.32% | −32.79% | −21.55% | −20.44% |
| IQ4, encrypted | +19.74% | −14.60% | −20.16% | −38.80% | −43.86% | −39.96% | −38.27% |

Throughput improved in every main case versus v0.3.0. The best IQ4 improvement was 45.91%. IQ4 traffic savings ranged from 0.25% to 62.17%. All versions already used Zstd level 3. This comparison did not reach 90% bandwidth savings or the 99.99% performance target. A 99.99% reduction in traffic on the 256 B plain PhpRedis case would leave less than a byte per job, down from 7,462.20 bytes. This build used 5,884.16 bytes with IQ4. The protocol still delivers a complete job to each worker.

## Measurement and verification

The [25,000-job main run](../results/lazy-dispatch.jsonl) rotated five configurations across five batches for each case. We report each case's median, then the median percentage change across matching cases. Each case has equal weight. The benchmark inspected the two Laravel events on each of five warm-up pushes. It verified eager versus deferred initialization, removed the observers for timing and checked job contents, order, frame types, tag indexes, script counts and Horizon metrics. The [repeat](../results/lazy-dispatch-retest.jsonl) and [listener samples](../results/dispatch-listeners.jsonl) are recorded separately.

CPU and Redis client traffic are per job. Total jobs/s uses the elapsed time to enqueue and drain sequentially. Total PHP peak uses the larger incremental heap peak of those two phases. Redis memory measures key sizes per job while queued and after completion. Total traffic includes requests and replies for dispatch, drain and one full dashboard read per job. It excludes TLS, network headers and replication.

The benchmarks used PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, PhpRedis 6.3, Predis 3.8.2 and Redis 8.2.3 on a shared macOS machine. These loopback tests do not simulate production handlers, multi-zone latency or a billing model. Small timing differences can be noise.

Both clients passed the standalone suites on Laravel 12.78 and 13.48. [Dispatch tests](../tests/lazy-dispatch.php) covered plain and encrypted jobs, delayed execution, metadata reads, mutation, vetoes, cloning, serialization, invalid UTF-8, hooks, commit and rollback. [Event tests](../tests/events.php) checked Laravel and Horizon JSON together with all four combinations of the two switches. The Laravel 13 checks included three-primary Cluster delivery, Redis memory pressure, ACL fallback and mixed-version exchanges with compatible writers. All local runs used PHP 8.5.13. The installed PHP 8.4 runtime lacked a required system library.

## Reproduce

Rebuild the CSVs from the recorded samples using Python 3.10+ in the package root.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/lazy-dispatch.jsonl "$work/lazy-dispatch.csv" --lazy-dispatch
cmp results/lazy-dispatch.csv "$work/lazy-dispatch.csv"
python3 benchmarks/dispatch-listeners.py results/dispatch-listeners.jsonl "$work/dispatch-listeners.csv"
cmp results/dispatch-listeners.csv "$work/dispatch-listeners.csv"
python3 benchmarks/counters.py results/lazy-dispatch-retest.jsonl "$work/lazy-dispatch-retest.csv" --lazy-dispatch-retest
cmp results/lazy-dispatch-retest.csv "$work/lazy-dispatch-retest.csv"
```

For fresh measurements, prepare the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use PHP 8.4+ and a Git checkout with both reference revisions and source fingerprint `6358a36a5995474eae5264cb99cc478fe135627799e9c5f3c43337264ff64dc7`. Use dedicated disposable loopback Redis instances. **The main run clears database 0 and the script cache on port 16386.** Set `jobs_socket` to that instance's private socket. The listener run writes synthetic jobs and reads server-wide counters on port 16382. Keep the instances free of other work.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 70f8323
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/counters.py "$work/main.jsonl" "$work/main.csv" --lazy-dispatch \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/70f8323" --run-id "$id"
python3 benchmarks/counters.py "$work/retest.jsonl" "$work/retest.csv" --lazy-dispatch-retest \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/70f8323" --run-id "$id"
for client in phpredis predis
do
    REDIS_CLIENT=$client REDIS_PORT=16382 php -d opcache.enable_cli=0 benchmarks/dispatch-listeners.php "$stock"
done > "$work/listeners.jsonl"
python3 benchmarks/dispatch-listeners.py "$work/listeners.jsonl" "$work/listeners.csv"
```
