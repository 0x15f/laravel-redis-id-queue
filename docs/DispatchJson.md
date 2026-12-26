# Dispatch event encoding

The producer now spends less time preparing the JSON that Laravel and Horizon expose to listeners. Across 32 synthetic workloads, median dispatch PHP CPU fell **1.32% with the default writer and 2.19% with IQ4** compared with `d1b16b9`. The change helped most with large commands. It had little effect on total throughput and no material effect on memory or Redis traffic.

## What changed

Laravel passes a raw JSON string to its queue listeners. Horizon adds fields such as tags and the dispatch timestamp, then exposes a second string with different Unicode escaping. This change reduces the cost of building those two strings. It requires no job changes, new settings or reader upgrade.

* For object dispatches with an eligible command of at least 16 KiB, the producer can use the [event encoder](../src/EventJson.php) already used by workers. It encodes the metadata and inserts the command only when every byte is in the JSON-safe subset of Base64 and there is exactly one eligible slot. This copies an opaque string. Laravel still performs encryption and decryption.
* Hook objects, references, floats and nested metadata keep the normal PHP encoder. This avoids calling a custom serializer twice. Invalid UTF-8 still produces Laravel’s `InvalidPayloadException` before any job or event is sent.
* For reusable JSON, [the Horizon payload builder](../src/PendingPayload.php) checks whether the original is ASCII. Valid UTF-8 has equal byte and code point counts only for ASCII. The first 1,024 bytes are checked for non-ASCII text so a Unicode-heavy job can skip the full scan. Native mbstring can count a validated string in blocks. Without the extension, the previous byte-range expression runs. Existing Horizon fields and non-ASCII JSON still use full encoding. Unicode in newly appended tags is escaped separately.

The [event tests](../tests/events.php) compare both raw strings with PHP's encoder, check delivery order and decrypt the original command. They cover duplicate command slots, custom serialization, existing tags, invalid UTF-8, eager events and lazy events. Encoding does not alter the Redis frame, script count, timer sampling, queue acknowledgement or retry semantics.

## Dispatch versus the previous build

“Lower dispatch CPU” counts cases where the median PHP time spent enqueueing a job fell. “Large” covers the 64 and 256 KiB fields. Job labels describe the input before serialization or encryption. A tagless job carries no tags. A job with an unmonitored tag still requires a monitoring check.

| Writer and jobs | Lower dispatch CPU | Dispatch PHP CPU | Dispatch jobs/s | Dispatch peak | Total jobs/s | Total PHP CPU | Total Redis CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | 22/32 | −1.32% | +1.12% | ≈0% | −0.50% | −0.26% | +0.66% |
| Default, 256 B to 4 KiB | 9/16 | −0.27% | −0.39% | ≈0% | −0.12% | −0.26% | −0.36% |
| Default, 64 to 256 KiB | 13/16 | −2.36% | +1.43% | ≈0% | −0.71% | −0.51% | +1.11% |
| Default, large plain | 6/8 | −2.28% | +1.12% | ≈0% | −0.91% | −0.38% | +0.82% |
| Default, large encrypted | 7/8 | −2.62% | +2.56% | ≈0% | −0.64% | −0.51% | +1.97% |
| Default, large tagless | 6/8 | −2.65% | +2.46% | ≈0% | +0.17% | −0.61% | +0.64% |
| Default, large PhpRedis | 8/8 | −2.36% | +1.43% | ≈0% | −0.42% | −0.40% | +1.66% |
| Default, large Predis | 5/8 | −2.53% | +2.26% | ≈0% | −0.91% | −0.51% | +1.11% |
| IQ4, all | 28/32 | −2.19% | +1.22% | ≈0% | +0.43% | −0.64% | +0.18% |
| IQ4, 256 B to 4 KiB | 12/16 | −1.22% | +0.81% | ≈0% | −0.19% | +0.05% | −0.40% |
| IQ4, 64 to 256 KiB | 16/16 | −2.44% | +1.96% | ≈0% | +0.53% | −1.43% | +0.67% |
| IQ4, large plain | 8/8 | −2.37% | +1.22% | ≈0% | +0.04% | −1.50% | +0.74% |
| IQ4, large encrypted | 8/8 | −2.60% | +2.45% | ≈0% | +1.04% | −1.35% | −0.14% |
| IQ4, large tagless | 8/8 | −2.44% | +1.96% | ≈0% | +1.08% | −1.44% | +0.30% |
| IQ4, large PhpRedis | 8/8 | −2.62% | +1.32% | ≈0% | +0.18% | −1.32% | +0.94% |
| IQ4, large Predis | 8/8 | −2.44% | +2.23% | ≈0% | +1.27% | −1.53% | −0.03% |

With the default writer, 13 of 32 cases improved in total throughput. The range was −6.07% to +5.04%. IQ4 improved in 18 of 32 cases, ranging from −3.89% to +3.50%. The largest default slowdown was a plain 64 KiB tagged catalog job on PhpRedis. Dispatch PHP CPU fell 4.90% in that case while Redis CPU rose 5.94%. The worker path and Redis scripts did not change. These timings do not establish a consistent increase in end-to-end throughput.

An exploratory build without the early Unicode check used 2.33% more dispatch CPU for encrypted 64 KiB mixed jobs on PhpRedis with IQ4. The final build used 2.19% less on that case. The tables use only the final run.

## Cost of building the strings

The [isolated probe](../benchmarks/dispatch-events.php) starts with an existing, reusable payload and builds both raw strings. It checks each pair against PHP's encoder before and after timing. This excludes encryption, serialization of the job, deciding whether the payload is reusable, the queue codec and all Redis work. The Base64 sample models the character set of an encrypted command. The serialized and Unicode samples exercise escaping. The [recorded trials](../results/dispatch-events.jsonl) alternate the previous and current snapshots eight times for a total of 130,944 pairs.

| Command | Length | Previous µs | Current µs | CPU | Previous peak KiB | Current peak KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| base64 | 4 KiB | 4.60 | 4.09 | −11.09% | 17.3 | 17.3 |
| serialized | 4 KiB | 13.23 | 12.04 | −9.00% | 17.3 | 17.3 |
| unicode | 4 KiB | 20.09 | 20.32 | +1.12% | 21.1 | 21.1 |
| base64 | 16 KiB | 15.47 | 9.14 | −40.94% | 41.3 | 41.3 |
| serialized | 16 KiB | 49.90 | 44.19 | −11.44% | 65.3 | 65.3 |
| unicode | 16 KiB | 77.02 | 78.94 | +2.49% | 61.1 | 61.1 |
| base64 | 64 KiB | 59.61 | 30.53 | −48.79% | 137.3 | 137.3 |
| serialized | 64 KiB | 197.84 | 170.24 | −13.95% | 233.3 | 233.3 |
| unicode | 64 KiB | 306.98 | 305.12 | −0.61% | 221.1 | 221.1 |
| base64 | 256 KiB | 235.48 | 117.17 | −50.24% | 521.3 | 521.3 |
| serialized | 256 KiB | 782.81 | 673.19 | −14.00% | 905.3 | 905.3 |
| unicode | 256 KiB | 1220.75 | 1224.47 | +0.30% | 861.1 | 861.1 |
| base64 | 1024 KiB | 1100.94 | 559.00 | −49.23% | 2057.3 | 2057.3 |
| serialized | 1024 KiB | 3449.94 | 2974.94 | −13.77% | 3593.3 | 3593.3 |
| unicode | 1024 KiB | 5411.06 | 5356.00 | −1.02% | 3429.1 | 3429.1 |

The largest reduction was 50.24% for a 256 KiB Base64 command. Unicode-heavy samples ranged from −1.02% to +2.49%. Do not apply the isolated savings to the entire dispatch.

## Cumulative changes since v0.3.0

Every tested case completed faster than v0.3.0. The default writer gained 10.63% to 37.68% in total jobs/s. IQ4 gained 11.43% to 33.06%. The gains here include earlier queue and Horizon changes.

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued memory | Retained memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +19.78% | −17.44% | −15.16% | −20.68% | −5.93% | −0.32% | ≈0% |
| Default, 256 B to 4 KiB | +23.96% | −17.44% | −19.37% | −12.30% | −24.05% | −0.72% | +0.02% |
| Default, 64 to 256 KiB | +15.85% | −16.33% | −12.56% | −24.70% | −1.40% | −0.08% | ≈0% |
| Default, tagged, none monitored | +22.70% | −17.44% | −18.86% | −20.08% | −6.12% | −0.33% | ≈0% |
| Default, tagless | +15.59% | −14.02% | −10.80% | −21.44% | −2.66% | −0.11% | ≈0% |
| Default, monitored | +30.15% | −20.42% | −23.94% | −17.88% | −25.94% | −0.66% | +0.02% |
| Default, encrypted | +13.96% | −11.39% | −14.41% | −26.38% | −4.64% | −0.29% | ≈0% |
| IQ4, all | +20.57% | −14.86% | −19.55% | −20.68% | −38.13% | −27.58% | −22.12% |
| IQ4, 256 B to 4 KiB | +22.69% | −14.86% | −19.77% | −13.01% | −44.92% | −27.58% | −22.12% |
| IQ4, 64 to 256 KiB | +20.35% | −15.38% | −18.49% | −26.47% | −31.40% | −21.45% | −20.56% |
| IQ4, tagged, none monitored | +21.63% | −14.35% | −19.77% | −20.08% | −37.71% | −27.67% | −22.43% |
| IQ4, tagless | +16.23% | −13.76% | −12.91% | −21.44% | −37.93% | −15.31% | −13.16% |
| IQ4, monitored | +30.39% | −20.83% | −24.75% | −17.88% | −46.55% | −14.39% | −11.72% |
| IQ4, encrypted | +18.33% | −12.27% | −19.80% | −28.14% | −43.86% | −34.07% | −31.32% |

The 38.13% median IQ4 traffic reduction gives each case equal weight. Summing the actual bytes across the measured mix gives **32.89% less traffic**, from 57,511 to 38,598 bytes per job. If 10 TB already running v0.3.0 matched that mix and every measured phase crossed zones, the difference would be about 3.29 TB. The [comparison with stock Horizon](../BENCHMARK.md) has a different baseline. Estimate production traffic by workload and phase, especially if dashboard reads rarely cross zones.

The 99.99% goal remains open. The median IQ4 throughput gain is 79.42 percentage points short. For the 256 B plain PhpRedis case, a 99.99% reduction from 7,463.58 client bytes per job would require fewer than one byte per job. That is incompatible with the current per-job protocol. This test measured 5,885.77 bytes with IQ4.

## How to read the numbers

The [main run](../results/dispatch-json.jsonl) compares v0.3.0, `d1b16b9` and the candidate. The two newer builds each run with the default writer and with IQ4. IQ4 enables [compact metadata](Metadata.md) and [encrypted command packing](Encryption.md#pack-encrypted-commands). Enable these separately only after upgrading all readers. Every configuration uses compact Horizon history, Zstd level 3, a 1,024-byte threshold, encrypted compression and separate Horizon metrics requests. Inline metrics and lazy events stay off.

Both PhpRedis and Predis run plain and encrypted jobs with these fields.

| Synthetic field | Monitoring | Jobs per batch |
| --- | --- | ---: |
| 256 B catalog | One tag, none monitored | 150 |
| 4 KiB catalog | One tag, none monitored | 100 |
| 4 KiB catalog | Monitored | 125 |
| 4 KiB catalog | No tags | 85 |
| 64 KiB mixed | One tag, none monitored | 60 |
| 64 KiB catalog | One tag, none monitored | 40 |
| 64 KiB catalog | No tags | 60 |
| 256 KiB mixed | No tags | 20 |

Each of the five settings rotates through all five run positions. The [CSV](../results/dispatch-json.csv) reports the median of five batches per case and setting. The group summaries take the median of the per-case percentage changes. Only the first 20 cases overlap the [inline metrics study](InlineMetrics.md). The workload mix, timing and flags differ between studies.

Dispatch measures enqueue only. Total jobs/s divides the number of jobs by sequential enqueue and drain time. CPU is per job. PHP peak is the additional heap within a batch. The total peak uses the larger of enqueue and drain. Redis key memory includes queue and Horizon keys before and after processing. Traffic includes both directions of dispatch, drain and a full dashboard read per job. These counters exclude network headers, TLS, replication and unrelated traffic.

The harness verifies job order and content, frame type, compression, tags, queue and job counters, monitoring indexes, and the number of warm script calls. Each measured candidate job uses two enqueue scripts and five drain scripts. This is a synthetic loopback test on shared macOS with PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. Small changes can be timing noise. Network distance, real handlers and payload distributions can change the result.

## Reproduce

Regenerate the recorded CSVs from the package root with Python 3.10 or later.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/dispatch-json.jsonl "$work/dispatch-json.csv" --dispatch-json
cmp results/dispatch-json.csv "$work/dispatch-json.csv"
python3 benchmarks/dispatch-events.py results/dispatch-events.jsonl "$work/dispatch-events.csv"
cmp results/dispatch-events.csv "$work/dispatch-events.csv"
```

For a fresh run prepare the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use the measured source tree with fingerprint `ccdbd46d1a1e95e847c5e9ddeaf2ed4fa5cda8fa8b7cc372ded9a737b668bdf7` and the two comparison refs. The event-string probe runs locally without Redis.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 d1b16b9
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
python3 benchmarks/dispatch-events.py "$work/events.jsonl" "$work/events.csv" \
    --horizon "$stock" --previous "$work/d1b16b9"
```

**The main benchmark clears database 0 and the Redis script cache.** Use a dedicated disposable loopback instance on port 16386. Set `jobs_socket` to its private Unix socket and continue in the same Bash session.

```bash
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/counters.py "$work/jobs.jsonl" "$work/jobs.csv" --dispatch-json \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/d1b16b9" --run-id "$id"
```

## Compatibility checks

The local suite ran on Laravel 12.78 and 13.48 with both Redis clients. It covered queued JSON migration, encrypted delivery, retries, stale leases, low-memory handling and receipt recovery. Three-primary Cluster checks on Laravel 13.48 ran with inline metrics on and off. Separate processes exchanged jobs with both v0.3.0 and `d1b16b9` in both directions using compatible writer settings. These checks do not validate production network topology or failover.
