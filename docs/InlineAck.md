# One Redis request for acknowledgement and Horizon completion

On a warmed standalone worker, `ID_QUEUE_INLINE_ACK=true` saved one request per successful job. With inline metrics already enabled, median worker throughput rose **17.44%** and Redis CPU during processing fell **20.93%**. Enqueue and drain together ran **11.77%** faster than `caad0a5` across 32 workloads. This change saved about **11 protocol bytes per job**. Peak PHP heap and Redis key memory barely changed.

## When to enable it

Try this on a small worker pool that uses `horizon-id` and compact Horizon history on the same stable standalone Redis database. Both clients need matching credentials, predictable prefixes, primary reads and permissions for their respective keys. Horizon’s `use` must name the queue’s Redis connection. See [how the driver verifies the two connections](InlinePush.md#when-to-enable-it). Leave this option off if tenants, databases, endpoints or credentials change during a connection’s lifetime.

```dotenv
ID_QUEUE_INLINE_ACK=true
```

The setting is **off by default**. Refresh cached configuration and restart workers. Compare worker throughput, CPU, job runtime, expired leases, failed jobs and completed dashboard counts against a pool with the option off. Set it back to `false` and restart workers after refreshing configuration to roll back. Producers, payload formats and job classes need no changes. The setting works independently of [inline push](InlinePush.md).

**Timing changes.** The driver prepares a completion timestamp before removing the lease. If [inline metrics](InlineMetrics.md) is also enabled, it samples the timer before the acknowledgement round trip. Short jobs can appear faster to Horizon’s balancer even when handler time is unchanged. Separate metrics still run after completion. Compare scaling and runtime alerts before expanding a rollout.

**Recovery takes priority.** Enabling [dashboard receipts](../OPERATIONS.md) keeps the separate acknowledgement and repair path. Keep receipts enabled if you rely on them. Redis Cluster also keeps separate requests. Failures, Horizon retry children, deferred events, earlier observers, wrapped listeners and unsupported repositories can use the normal path. A released job still goes through the queue’s release script.

## What happens on failure

The [combined script](../src/InlineAck.php) runs the same [lease checks](../src/Store.php) and [Horizon completion logic](../src/DashboardRepository.php) as the separate operations. Its first use on a Horizon client can require a short-lived marker write. Warm producers and workers can share that marker. Redis checks its existence before any queue mutation.

| Outcome | Worker behavior |
| --- | --- |
| Marker missing or Redis rejects the combined key list before execution | Run the ordinary acknowledgement and completion. |
| Lease token changed or reservation gone | Leave the newer job alone. Skip `JobDeleted`, history and metrics. |
| Lease removed, history missing or monitoring needs a fresh lookup | Dispatch `JobDeleted` with the original payload. The normal listener can restore the row or check tags again. |
| Lease removed and completion succeeded | Dispatch the original event. The first listener skips the completed write once. The metrics listener also skips its increment if the script already recorded it. Later observers see the finished record. |
| Lease removed, then an index or counter fails | Mark the job acknowledged and surface the error. Check history and metrics for partial updates. Never assume the handler needs to run again. |
| Transport failure with an unknown result | Surface the error without replaying the command. Check business state before retrying. |

Redis scripts prevent interleaving but do not roll back earlier writes. Under memory pressure, local Redis accepted the removal and dashboard completion, then rejected a separate metrics update. A second delete left the counter unchanged. An interruption before acknowledgement can still lead to another delivery. Keep handlers idempotent.

## Compared with caad0a5

Both newer builds used the same writer and inline metrics settings. Only the candidate used inline acknowledgement. Worker measurements include poll, migration when due, reservation, handler, acknowledgement and Horizon updates. Jobs/s covers enqueue plus processing. The [main CSV](../results/inline-ack.csv) breaks out each client and payload.

| Workload | Cases | Worker jobs/s | Worker PHP CPU | Worker Redis CPU | Worker traffic | Jobs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 32 | +17.44% | −3.52% | −20.93% | −0.39% | +11.77% |
| No job tags | 8 | +17.44% | −2.32% | −20.07% | −0.44% | +11.77% |
| Tagged, empty monitoring set | 16 | +16.17% | −2.82% | −20.99% | −0.31% | +11.00% |
| Monitored | 8 | +19.49% | −5.27% | −20.93% | −0.40% | +13.07% |
| Encrypted | 16 | +16.27% | −2.16% | −20.49% | −0.35% | +10.31% |
| Plain | 16 | +18.56% | −4.01% | −21.06% | −0.41% | +12.66% |
| 256 B | 12 | +19.09% | −3.64% | −20.68% | −0.46% | +13.14% |
| 4 KiB | 16 | +17.39% | −3.82% | −21.10% | −0.35% | +11.46% |
| 64 KiB mixed | 4 | +6.15% | −1.63% | −17.08% | −0.03% | +1.84% |
| Delayed, immediately due | 4 | +12.95% | −1.70% | −20.25% | −0.25% | +8.59% |

All 32 inputs measured faster in jobs/s, by 0.38% to 21.85%. The smallest gain was the 64 KiB encrypted PhpRedis case. Enqueue plus drain used 1.93% less PHP CPU and 15.89% less Redis CPU at the median. PHP CPU rose in six cases by up to 5.63%. Total traffic including dashboard reads fell 0.17%. The median change in PHP heap and both Redis key memory measures rounded to zero.

Across 10,800 jobs per build, worker script requests fell from 43,248 to 32,448. Immediate jobs used three warm requests instead of four. Each delayed batch added two requests on both builds. This count excludes commands executed inside Lua. The producer still submits the same frame. The combined script sends the proof key and separate queue and history keys, so the byte savings are small.

### With inline metrics off

The [separate metrics control](../results/ack-separate.csv) used one unmonitored tag and 4 KiB catalog fields. Worker scripts fell from five to four per job. Median worker throughput rose 14.94%, worker PHP CPU fell 2.26% and worker Redis CPU fell 18.37%. Including enqueue, throughput rose 6.72% and PHP CPU **increased 3.02%**. Three of four cases improved in jobs/s. The encrypted Predis case slowed 0.46%. These three-rotation controls are separate from the main results.

## Cumulative results versus v0.3.0

These figures include the earlier optimizations and the optional settings below. The [previous report](PushMembership.md) used a different workload mix and had inline metrics disabled. Use the paired comparison above to judge the cost of this specific change.

| Workload | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Total traffic | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 32 | +69.18% | −19.92% | −53.43% | −3.12% | −51.88% | −28.03% | −22.17% |
| No job tags | +57.50% | −16.00% | −45.43% | −1.95% | −54.83% | −22.84% | −17.45% |
| Tagged, empty monitoring set | +72.39% | −23.05% | −54.14% | −6.95% | −51.70% | −28.14% | −22.87% |
| Monitored | +88.18% | −26.91% | −54.27% | −1.72% | −56.01% | −27.85% | −22.24% |
| Encrypted | +61.23% | −15.74% | −53.43% | −4.17% | −57.84% | −28.14% | −23.67% |
| Plain | +85.02% | −26.08% | −53.34% | −2.89% | −33.94% | −0.77% | −0.02% |

Gains in jobs/s ranged from 33.47% to 101.51%. Only one case exceeded 99.99%, a monitored 256 B plain Predis job that went from 638.6 to 1,286.9 jobs/s. The median was 30.81 percentage points short of the throughput target. Including dashboard time, median throughput rose 62.16%.

Traffic fell 25.27% to 70.18% per workload. Across the whole synthetic mix, protocol traffic went from 279,107,594 to 134,454,120 bytes, down 51.83%. The median saving fell 38.12 points short of the 90% bandwidth target. The CPU and memory savings were also below 99.99%. These measurements cannot predict a production bandwidth bill.

## Method

The [benchmark](../benchmarks/inline-ack.py) ran 32,400 jobs across 540 batches of 60, plus 2,160 controls. The main run used PhpRedis 6.3 and Predis 3.8.2, plain and encrypted jobs, and eight inputs. The 256 B and 4 KiB catalog jobs ran with no tags, one tag and an empty monitoring set, or a monitored tag. Two more tagged inputs used an empty monitoring set, a 64 KiB mixed field and a 4 KiB job scheduled with zero delay. We rotated all three builds through six orders for the smaller fields and three for 64 KiB. The control used three orders.

The local macOS fixture used PHP 8.5.13, Redis 8.2.3, Horizon 5.52.0 and Laravel 13.48. All builds used Zstd level 3 with a 1 KiB threshold, encrypted compression and compact history. Both newer builds enabled [inline push](InlinePush.md), [IQ4](Metadata.md) and [packed encrypted commands](Encryption.md#pack-encrypted-commands). Upgrade readers before enabling the two writer changes. The measurements use eager events. Every batch checked frame versions, command hashes, attempts, delivery, script counts, tag indexes, metrics and dashboard records. The separate control used the same worker and writer settings except for inline metrics.

Percentages compare the medians of matched runs within each workload, then take the median across workloads. Each workload has equal weight. Small timing differences can reflect local load. Total traffic includes one dashboard read per job, in pages of 25, 25 and 10. Redis protocol bytes exclude TCP headers, TLS and replication. The peak heap measure is the larger incremental PHP peak during enqueue or drain. It excludes process RSS and native allocations. Queued and retained Redis memory sum key usage before and after drain, including Horizon.

The [acknowledgement tests](../tests/inline-ack.php) cover stale lease rejection, releases, encrypted jobs, monitored and unmonitored tags, missing history, failed jobs, timer cleanup, observer order, deferred delivery, missing markers and errors before and after lease removal. [Pressure tests](../tests/pressure.php) exercise split Redis permissions and a rejected metrics write. Both clients passed the standalone suites on Laravel 12.78 and 13.48. The Laravel 13.48 suite also checked the three-primary Cluster fallback. Mixed-version tests used compatible formats with v0.3.0 and packed IQ4 with `caad0a5`. These local checks used PHP 8.5 only. No production traffic or replica failover was tested in this run.

## Reproduce

From the package root with Python 3.10+, rebuild both CSVs from the [main samples](../results/inline-ack.jsonl) and [control samples](../results/ack-separate.jsonl).

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/inline-ack.py results/inline-ack.jsonl "$work/inline-ack.csv"
cmp results/inline-ack.csv "$work/inline-ack.csv"
python3 benchmarks/inline-ack.py results/ack-separate.jsonl "$work/ack-separate.csv" --separate-metrics
cmp results/ack-separate.csv "$work/ack-separate.csv"
```

For fresh measurements use a checkout of this revision with Git history and set `stock` to the absolute path of the [locked Horizon fixture](../TESTING.md#prepare-the-test-app). **Use a dedicated disposable loopback Redis server with no other clients.** The benchmark clears database 0 and the script cache on port 16386. Point `jobs_socket` at that server’s private Unix socket.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 caad0a5; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
args=(--horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/caad0a5" --run-id "$id")
python3 benchmarks/inline-ack.py "$work/live.jsonl" "$work/live.csv" "${args[@]}"
python3 benchmarks/inline-ack.py "$work/control.jsonl" "$work/control.csv" "${args[@]}" --separate-metrics
```
