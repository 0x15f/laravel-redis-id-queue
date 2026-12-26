# Send one job body to Redis for both the queue and Horizon

On warmed connections, enabling `ID_QUEUE_INLINE_PUSH` increased median dispatch throughput by **22.27%** and cut dispatch traffic by **43.97%** against `4eb23af` with the default writer. Including workers and one full dashboard read per job, traffic fell **19.76%**. Enqueue and drain together ran **7.45%** faster. The option is off by default. A fresh PhpRedis client sending one job was 3.87% slower.

## When to enable it

Try `ID_QUEUE_INLINE_PUSH=true` on a producer that sends many immediate or [delayed jobs](DelayedPush.md) per Horizon client. Use `horizon-id`, compact dashboard storage and one stable standalone Redis database for both connections. Horizon's `use` must name the queue's Redis connection. Use identical credentials and permissions for both prefixes. Keep `noeviction` and leave room for the backlog, pending history and temporary keys.

Rebuild cached configuration and restart long-lived producers. Compare dispatch latency, Redis CPU, memory and pending counts against producers with the flag off. To roll back, unset the flag and repeat the configuration and restart steps. This option changes no job class, payload format, reader requirement or queue key. It works with encrypted jobs. [IQ4 metadata](Metadata.md) and [encrypted packing](Encryption.md#pack-encrypted-commands) are separate writer changes that require upgrading readers first.

Leave it off when a client can switch databases, credentials, tenants or endpoints during its lifetime, including behind a routing proxy. The driver compares client settings and checks for a random key written through Horizon. Visibility of that key does not prove that both clients still point to the same server. For example, a manual `SELECT` on a warmed Predis Horizon client can leave a valid marker in its previous database.

### What changes on dispatch

1. The standard Horizon pending listener prepares the history write. The driver stages it only for that event's payload and only while dispatch runs synchronously.
2. On first use the Horizon client sets a random `<horizon prefix>idq:inline:<32 hex digits>` key with a 120-second expiry. It contains the value `1`. The driver caches the key for 110 seconds per client. Plan for roughly two minutes of keys if every request opens a new client.
3. A queue-side script checks the marker before any writes. It receives the compressed or raw frame once, records pending history, then inserts the queue entry. The two records have independent lifetimes. Removing the history cannot remove a queued job. Once warm, this takes one enqueue script instead of two.
4. For tagged jobs the same script can [check live membership](PushMembership.md). If the monitoring set is empty, the producer normally sends no tag arguments. When populated, the first push uses the normal lookup and subsequent eligible pushes send up to 16 tags totaling at most 512 bytes. The first synchronous listener can use the result immediately. Jobs without tags skip the check.

Cluster, raw pushes, custom delay classes, receipt-backed publication, frames over 1 MiB, alternate event dispatchers, custom pending listeners and unsupported listener versions use the regular path. The optimization checks the exact Horizon 5.52.0 `StoreJob` implementation. A listener upgrade can turn it off automatically. The separate `ID_QUEUE_REUSE_PENDING` option can still apply to ordinary pushes.

If the marker is missing or its creation is denied by ACL, the driver can issue the two writes separately. It also recognizes a key permission rejection before the combined script starts. **Redis script errors do not roll back earlier writes.** A queue failure can leave pending history, and a disconnect can leave the outcome unknown. The driver does not replay the script on ambiguous failures. Keep handlers idempotent and monitor stale pending records. This option provides no exactly-once guarantee.

## Warm producers

Each row shows the median change across matching workloads compared with `4eb23af`. Both sides use the same writer. Default uses the existing format and IQ4 enables compact metadata and encrypted packing. Both compress eligible encrypted commands before encryption. Positive percentages mean the metric increased. The first five numeric measurements after the count cover dispatch alone.

| Writer and jobs | Faster pushes | Pushes/s | PHP CPU | Redis CPU | Push traffic | PHP peak | Total jobs/s | Total traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | 24/24 | +22.27% | −1.24% | −32.66% | −43.97% | +0.13% | +7.45% | −19.76% |
| Default, 256 B to 4 KiB | 16/16 | +25.76% | −2.01% | −30.65% | −40.80% | +1.65% | +7.75% | −16.95% |
| Default, 64 KiB | 8/8 | +11.10% | −0.02% | −37.02% | −49.23% | ≈0% | +3.38% | −24.20% |
| Default, tagless | 8/8 | +21.61% | −1.12% | −41.90% | −46.52% | ≈0% | +7.54% | −21.58% |
| Default, tagged, none monitored | 12/12 | +24.04% | −1.94% | −31.47% | −42.72% | +1.13% | +7.76% | −18.57% |
| Default, monitored | 4/4 | +18.01% | −1.23% | −22.63% | −40.97% | +0.78% | +4.47% | −17.88% |
| Default, encrypted | 12/12 | +22.35% | −1.12% | −32.92% | −44.65% | ≈0% | +6.89% | −19.96% |
| Default, PhpRedis | 12/12 | +23.17% | −1.24% | −32.37% | −43.97% | +0.31% | +7.58% | −19.76% |
| Default, Predis | 12/12 | +21.52% | −1.24% | −32.66% | −43.97% | +0.13% | +7.04% | −19.77% |
| IQ4, all | 24/24 | +23.23% | −1.24% | −31.22% | −40.79% | +0.08% | +7.97% | −17.41% |
| IQ4, 256 B to 4 KiB | 16/16 | +24.42% | −1.24% | −29.52% | −39.42% | +1.69% | +7.99% | −15.98% |
| IQ4, 64 KiB | 8/8 | +12.84% | −1.24% | −39.81% | −48.86% | ≈0% | +7.57% | −23.82% |
| IQ4, tagless | 8/8 | +26.83% | −1.19% | −43.62% | −45.07% | ≈0% | +9.17% | −20.39% |
| IQ4, tagged, none monitored | 12/12 | +22.65% | −1.05% | −30.01% | −40.31% | +1.15% | +7.54% | −16.76% |
| IQ4, monitored | 4/4 | +20.15% | −3.10% | −23.62% | −38.75% | +0.80% | +9.06% | −16.34% |
| IQ4, encrypted | 12/12 | +18.48% | −1.00% | −31.22% | −41.74% | ≈0% | +6.95% | −17.65% |
| IQ4, PhpRedis | 12/12 | +23.23% | −0.42% | −30.54% | −40.78% | +0.32% | +8.08% | −17.40% |
| IQ4, Predis | 12/12 | +23.31% | −1.57% | −31.64% | −40.79% | +0.08% | +7.86% | −17.41% |

Every case improved on push rate. Total throughput improved in 21 of 24 default cases and 23 of 24 IQ4 cases. The largest total slowdown was 4.32% on Predis with plain 64 KiB tagless catalog jobs. In that case dispatch sped up by 16.98%. Dispatch PHP CPU rose in six default and five IQ4 cases, by as much as 8.70%. Dispatch peak heap rose up to 5.62%. With both formats the median change in queued Redis key memory was +0.01%. The marker used 96 bytes per client in Redis key measurements, excluding server overhead.

## Short requests

These [3,504 pushes](../results/push-start.csv) compare this build with the flag off and on. Each of 12 trials per size used a fresh Horizon client that had already connected and issued a ping. The order alternated. Redis scripts and the queue connection stayed warm. Each job contained a 4 KiB repetitive encrypted field. Both runs used IQ4, packing and inline metrics. Timing includes the marker write and excludes drain. The harness checked execution and throughput counters after every batch.

| Client | Jobs | Off µs/job | On µs/job | PHP CPU | Redis CPU | Peak | Client traffic |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| phpredis | 1 | 517.8 | 537.8 | +5.04% | −0.51% | ≈0% | −27.12% |
| phpredis | 8 | 402.1 | 338.5 | +3.75% | −34.61% | +0.85% | −32.40% |
| phpredis | 64 | 411.4 | 327.1 | +1.32% | −41.52% | +0.85% | −33.06% |
| predis | 1 | 471.8 | 467.5 | +2.76% | −3.90% | ≈0% | −27.12% |
| predis | 8 | 486.5 | 376.8 | −4.98% | −35.09% | +0.73% | −32.40% |
| predis | 64 | 425.7 | 331.2 | −1.77% | −41.92% | +0.73% | −33.06% |

For one push, the extra marker write used the saved round trip. PhpRedis latency increased by about 20 µs and Predis latency decreased by about 4 µs. At eight pushes, both clients spent less wall time per job. A first request that also needs script loading or a new TCP connection can take longer.

## Cumulative results against v0.3.0

These [24 workloads](../results/inline-push.csv) include all changes since v0.3.0. All five builds and writer combinations use Zstd level 3 and compact Horizon history. **The baseline already uses compression.** The CPU and throughput columns cover enqueue and drain. Traffic also includes a full Horizon read per job.

| Writer and jobs | Jobs/s | PHP CPU | Redis CPU | PHP peak | Traffic | Queued memory | Retained memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default, all | +30.83% | −16.48% | −26.95% | −19.81% | −26.16% | −0.48% | +0.02% |
| Default, 256 B to 4 KiB | +32.64% | −16.48% | −28.84% | −10.40% | −37.73% | −0.71% | +0.02% |
| Default, 64 KiB | +20.47% | −16.13% | −24.24% | −24.65% | −26.16% | −0.08% | +0.01% |
| Default, tagged, none monitored | +34.07% | −17.38% | −27.71% | −10.08% | −26.16% | −0.60% | +0.01% |
| Default, tagless | +24.82% | −14.85% | −23.63% | −21.50% | −28.89% | −0.30% | +0.02% |
| Default, monitored | +33.51% | −18.36% | −30.98% | −16.74% | −39.15% | −0.65% | +0.03% |
| Default, encrypted | +25.52% | −13.31% | −26.12% | −23.41% | −26.16% | −0.46% | +0.02% |
| IQ4, all | +32.10% | −15.60% | −27.67% | −19.81% | −50.56% | −27.56% | −22.10% |
| IQ4, 256 B to 4 KiB | +33.51% | −15.60% | −28.91% | −11.32% | −54.11% | −27.56% | −22.10% |
| IQ4, 64 KiB | +26.35% | −17.24% | −26.19% | −26.49% | −47.31% | −21.14% | −20.24% |
| IQ4, tagged, none monitored | +33.40% | −15.87% | −28.53% | −11.01% | −51.29% | −27.66% | −22.40% |
| IQ4, tagless | +25.20% | −13.79% | −25.56% | −21.50% | −50.52% | −15.21% | −13.06% |
| IQ4, monitored | +38.45% | −17.81% | −32.82% | −17.14% | −55.39% | −14.37% | −11.74% |
| IQ4, encrypted | +24.90% | −12.38% | −27.12% | −23.41% | −57.80% | −28.11% | −24.11% |

With IQ4, total throughput improved in all 24 cases by 15.06% to 51.12%. PHP heap peak increased in two cases by up to 3.25%. Traffic savings ranged from 25.19% to 67.68%. Even the best case fell short of 90%. A 99.99% reduction across workloads would require fewer than one byte per job for the 256 B plain PhpRedis case. It used 7,463.65 bytes on v0.3.0 and 5,093.53 bytes with IQ4. Neither the throughput target of +99.99% nor the resource targets were reached across workloads.

### What 10 TB would mean

Summing bytes across the measured jobs gives larger payloads more weight than the table medians. For **10 TB of v0.3.0 Redis client traffic** with this exact workload mix and one dashboard read per job, the measured ratios give 6.69 TB with inline push and 5.00 TB with inline push plus IQ4. For **10 TB of dispatch and worker traffic alone**, including history writes, those estimates are 5.81 TB and 4.38 TB. Actual cross-zone costs depend on which connections cross zones, the current driver and how often history is read. These estimates exclude replication, TLS and TCP/IP framing.

## Method and checks

The [warm run](../results/inline-push.jsonl) covered 56,500 jobs in 600 batches, rotating five configurations through each case five times. It used 256 B, 4 KiB and 64 KiB synthetic fields, a 1,024-byte compression threshold, plain and encrypted jobs, and separate cases for tagless, monitored and unmonitored tagged jobs. Inline metrics were off. Each case uses its median batch. Group summaries give each case equal weight. The startup run has [separate samples](../results/push-start.jsonl).

The harness retains the marker and its original expiry while clearing the warmed fixture between phases. It checks frames, content, execution, tags, monitoring indexes, job and queue counters, and script calls. A warmed combined push used one script instead of two. Candidate drain used five scripts per job. CPU and traffic are per job. Throughput uses the elapsed time for sequential dispatch and drain. PHP peak is additional heap per batch, taking the larger phase for total peak. Redis memory is the sum of measured key sizes divided by batch size, before and after drain.

These are shared macOS loopback measurements with PHP 8.5.13, Laravel 13.48, Horizon 5.52.0, Redis 8.2.3, PhpRedis 6.3 and Predis 3.8.2. Small timing changes can be noise. The tests did not measure production handlers or cross-zone latency.

The standalone suite passed on Laravel 12.78 and 13.48 with both clients. Tests covered listener ordering, stale leases, encrypted delivery, retries, migration, script reloads and concurrent consumers. Laravel 13 checks also covered cold and warm memory pressure, denied ACLs and three-primary Cluster fallback with the flag enabled. Separate processes exchanged compatible jobs with v0.3.0 and `4eb23af` in both directions. These tests do not establish production failover behavior.

## Reproduce

Rebuild both CSVs from the recorded samples with Python 3.10+ in the package root.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/inline-push.jsonl "$work/inline-push.csv" --inline-push
cmp results/inline-push.csv "$work/inline-push.csv"
python3 benchmarks/push-start.py results/push-start.jsonl "$work/push-start.csv"
cmp results/push-start.csv "$work/push-start.csv"
```

For fresh measurements prepare the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use a Git checkout with both reference revisions and the measured source fingerprint `dffb6d43a5741063a9162ea768102be6f1886ee9368a811b4410a09c92be7429`. Use two dedicated disposable loopback Redis instances. **The main run clears database 0 and the script cache on port 16386.** Set `jobs_socket` to that instance's private socket. The startup test writes synthetic jobs on port 16382 and reads server-wide counters. Keep both instances free of other traffic.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 4eb23af
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/counters.py "$work/main.jsonl" "$work/main.csv" --inline-push \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/4eb23af" --run-id "$id"
for client in phpredis predis
do
    REDIS_CLIENT=$client REDIS_PORT=16382 php -d opcache.enable_cli=0 benchmarks/push-start.php "$stock"
done > "$work/start.jsonl"
python3 benchmarks/push-start.py "$work/start.jsonl" "$work/start.csv"
```
