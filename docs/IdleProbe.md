# Idle polling

Use `ID_QUEUE_IDLE_PROBE=true` on a nonblocking connection that spends long periods polling empty queues. Across four empty-queue tests, median Redis traffic per poll fell **71.10%** and PHP CPU fell **30.99%** compared with `17b6f1c`. The benefit depends on how much traffic comes from empty polls. The first job after a quiet period may need **one additional Redis round trip**. The option is off by default.

## When to enable it

Start with a low-volume queue where latency can tolerate another request to Redis. Measure how often workers find no jobs, how often the queue also has no delayed or reserved jobs, and the latency of the first reservation after a gap. Busy queues, frequently scheduled jobs and workers with a tight first-job latency budget should keep the default. Existing workers with a finite `block_for` continue using the ordinary blocking path. This setting is independent of [wake-up notifications](Notifications.md).

Use a dedicated primary endpoint. A proxy routing read commands to lagging replicas can incorrectly report an empty queue and delay work. Leave this setting off if you cannot guarantee primary reads. The Cluster path uses a small Lua script to direct the check to the primary for the queue's slot. The performance measurements here cover standalone Redis.

Set the environment variable for the [rollout](Migration.md), or use `'idle_probe' => true` on an individual `redis-id` or `horizon-id` connection. Add `'idle_probe' => env('ID_QUEUE_IDLE_PROBE', false)` to any previously published package config. Refresh cached configuration and restart long-running workers. Check `php artisan id-queue:check redis` with your connection name. The reported flag reflects whether the option is enabled and blocking is off. Client and ACL eligibility are checked at runtime. To roll back, disable the flag and refresh workers and configuration. No queue format, key, job or producer change is required.

## What the worker checks

1. Two full polls must establish that there is no ready job and the delayed, reserved and lease keys are absent. A worker with wake-ups disabled also checks for an existing notification key. A queue with a future job or live reservation stays on the normal poll path.
2. On each eligible call the [worker](../src/IdQueue.php) asks Redis for a **fresh** count of the ready, delayed and reserved keys. A zero lets it skip generating a lease token and sending the full reservation script. The previous result alone can never skip a poll. During dual reads, legacy JSON jobs remain eligible.
3. When any key exists, the same call runs the ordinary [reservation script](../src/Store.php). This includes checks for due jobs and expired leases. A failed permission check or an unsupported key processor falls back to ordinary polling. Connection failures can still throw. No failed reservation is replayed by the probe.
4. After 30 successful probes the worker makes a full poll. If the first probe after the regular checks finds work, the worker waits 16 polls before building another idle streak. This limits the cost when a job repeatedly arrives just as the optimization would start. The hint table holds at most 64 queue names up to 256 bytes each per queue connection. It contains no jobs or secrets.

Standalone PhpRedis and stock Predis stream connections use a native multi-key `EXISTS`. The Cluster script uses the same three keys. The earlier full script already attempted an `EXISTS` check. No extra privilege is required to leave probing disabled. The full script now distinguishes a completely idle poll from a future job using an integer reply, saving one protocol byte on that path even with probing off.

## Results

Percentages compare the median for each client and workload, then take the median of those changes with equal weight. An idle operation is one empty pop. A job operation includes the specified empty polls, enqueue, reservation, a checked handler and acknowledgement, including Horizon writes. The first pop column measures the successful reservation call alone. Higher operations per second is better. Negative CPU, heap, latency and traffic values are savings.

### Compared with the previous build

| Workload | Cases | Ops/s | PHP CPU | Redis CPU | Peak PHP heap | Traffic | First pop time |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty queue | 2 | +7.08% | −27.50% | −6.61% | +0.63% | −71.14% | — |
| Four empty queues | 2 | +10.92% | −31.92% | −7.33% | +0.63% | −71.07% | — |
| Future job | 2 | −2.16% | +2.56% | +1.43% | +0.63% | ≈0% | — |
| Live lease | 2 | −1.47% | +2.93% | +1.27% | +0.63% | ≈0% | — |
| No empty polls per job | 6 | −2.11% | +3.06% | +1.45% | ≈0% | ≈0% | +1.73% |
| Two empty polls per job | 6 | −0.52% | +0.93% | +0.69% | ≈0% | +0.23% | +0.62% |
| Twelve empty polls per job | 6 | +0.97% | −4.32% | +0.37% | +0.01% | −27.74% | +28.74% |
| All job cases | 18 | −1.28% | +1.84% | +1.21% | ≈0% | ≈0% | +3.14% |

The single empty queue cost 570 bytes per poll on both clients before the change and 164.48 bytes with the probe. Its incremental PHP peak grew by 32 bytes. At 1,000 continuously empty polls per second, that difference is about **1.05 TB per 30 days** of Redis protocol traffic. It represents cross-zone traffic only if those bytes would cross zones. Multiply by the rate of eligible idle polls, not total application traffic.

On the same build with the setting switched on versus off, median traffic fell 71.05% across the four empty-queue cases. PHP CPU fell 30.85%, Redis CPU fell 7.27% and polling throughput rose 9.66%. The two-poll workload made six extra requests per 40 jobs after the cooldown was added. The twelve-poll workload made one extra request on every arrival. A 4 KiB encrypted job with an unmonitored tag on PhpRedis went from 14,570 to 10,529 bytes per operation versus `17b6f1c`. Successful reservation time rose from 342 to 427 µs.

### Cumulative results against v0.3.0

| Workload | Ops/s | PHP CPU | Redis CPU | Peak PHP heap | Traffic |
| --- | ---: | ---: | ---: | ---: | ---: |
| Empty queues | +117.00% | −63.97% | −54.28% | −23.93% | −89.11% |
| No empty polls per job | +27.24% | −13.34% | −25.88% | −22.18% | −37.38% |
| Two empty polls per job | +34.50% | −15.23% | −32.21% | −23.68% | −39.83% |
| Twelve empty polls per job | +62.38% | −28.47% | −42.29% | −23.67% | −61.73% |
| All job cases | +30.82% | −15.23% | −32.21% | −23.68% | −50.11% |

The cumulative comparisons include earlier changes such as [combined polling](Polling.md), script caching and [inline push](InlinePush.md). The empty poll on Predis went from 3,476 to 164.48 bytes, down 95.27%. PhpRedis went from 968 to 164.48 bytes, down 83.01%. Job traffic fell 26.06% to 87.17% across 18 cases. The 90% bandwidth goal and 99.99% improvements have not been achieved across workloads.

## Method

The [PHP fixture](../benchmarks/idle-probe.php) and [rotation and replay script](../benchmarks/idle-probe.py) test v0.3.0, `17b6f1c`, and the new build with the option disabled and enabled. Each build occupied every position once per client. The [raw data](../results/idle-probe.jsonl) include 416 samples with **11,520 jobs and 133,120 empty polls**. The [CSV](../results/idle-probe.csv) contains per-case medians. Preliminary runs used to tune the cooldown are excluded.

Each idle sample has 620 calls. Each delivery sample has 40 jobs, no simulated worker sleep and zero, two or twelve empty polls per job. The synthetic catalog fields are 256 B plain with no tags, 4 KiB encrypted with an unmonitored tag and 64 KiB encrypted with no tags. All use compact Horizon storage, Zstd level 3, a 1,024-byte threshold and encrypted compression. Both post-v0.3.0 builds enable inline push. No tags are monitored. The fixture checks command counts, FIFO execution, attempts, payload hashes, acknowledgement, queue state and completed dashboard records. Dashboard reads are outside the timed and metered sections.

Measurements used PHP 8.5.13, Laravel 13.48, Horizon 5.52, PhpRedis 6.3, Predis 3.8.2 and Redis 8.2.3 on local macOS. Incremental PHP heap excludes native allocations and RSS. Redis CPU includes background work and sampling. Timing varies on a shared host. Loopback measurements exclude cross-zone latency, replication, network headers and TLS. Production handlers and sleep intervals can change the results.

Local tests passed on Laravel 12.78 and 13.48 with both clients, including legacy JSON coexistence, encrypted delivery, expiry, stale lease fencing, permissions, memory pressure and missing decoders. The three-primary Cluster suite passed on Laravel 13.48. PHP 8.4 was unavailable locally.

## Reproduce

Replay from the package root with Python 3.10+.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/idle-probe.py results/idle-probe.jsonl "$work/idle.csv"
cmp results/idle-probe.csv "$work/idle.csv"
```

For live measurements, use the matching Git history and the [locked Testbench checkout](../TESTING.md#prepare-the-test-app) as `stock`. Start a dedicated Redis 8.2.3 instance on loopback port 16386 and set `jobs_socket` to its private Unix socket. Use a disposable instance with no other clients. The benchmark writes synthetic jobs under randomized prefixes and leaves test history to expire. Counters include commands inside scripts, so other traffic or a different server version can invalidate the checks.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 17b6f1c; do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
id=$(redis-cli -s "$jobs_socket" info server | tr -d '\r' | sed -n 's/^run_id://p')
python3 benchmarks/idle-probe.py "$work/live.jsonl" "$work/live.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/17b6f1c" --run-id "$id"
```
