# Polling without Redis wake-ups

When a worker blocks on an empty queue, it waits on the Redis list ending in `:notify`. A push or migration adds one token per ready job. Workers configured with `block_for=null` poll the ready list directly. If **every** worker does this, the tokens add Redis writes and replica traffic without waking anyone.

**The default stays on.** Keep it on for any queue with blocking readers or unknown consumers. A producer cannot see the configuration of other processes. A blocking reader can sleep until its timeout even while jobs are waiting if a producer or migrator omits tokens. Switching a blocking fleet to polling can also increase idle traffic or queue latency, depending on worker sleep intervals. Measure those before switching.

## Rollout and rollback

1. Inventory all workers and scheduled consumers using the same Redis database, prefix and queue name, including other applications. Set `block_for` to `null` on those connections. Restart workers with notifications still enabled. Wait for old workers to exit.
2. For application-wide rollout, set `ID_QUEUE_NOTIFY=false`. If you published your configuration earlier, add `'notify' => env('ID_QUEUE_NOTIFY', true)` to `config/id-queue.php`. For a manual `redis-id` or `horizon-id` connection, set `'notify' => false` on that connection. A per-connection override wins. Prefer a single connection as a canary.
3. Refresh cached configuration and restart producers and workers. Run `php artisan id-queue:check redis --queue=orders` with your own connection and queue on each deployment. Confirm `notify` is false and `block_for` is null. This command reports the local process only. Monitor wait times and [queue counts](../OPERATIONS.md#what-to-monitor) through a full traffic cycle.

To roll back, restore notifications on **all** producers and workers first, including those that migrate delayed jobs. Restart them before enabling blocking again. Leave existing Redis keys in place. Ready jobs stay in the FIFO list and both versions consume existing tokens. The driver rejects `notify=false` with a non-null `block_for` on the same connection. The setting leaves Laravel's legacy JSON queues alone.

## Full Horizon results

In the [43,500-job comparison](../results/notifications.csv), the new default ran faster than v0.3.0 in every one of the 16 cases. The smallest increase was 8.36% for encrypted 64 KiB mixed jobs on PhpRedis. Relative to `372a675`, the default improved throughput in ten cases and slowed down by 3.55% at worst, on plain 64 KiB mixed jobs with PhpRedis. Relative to `1be184a`, the build before the [delivery changes](Delivery.md), median throughput was still 0.20% lower. The small differences between recent builds may reflect timing noise.

| Configuration and reference | Jobs/s | PHP CPU | Redis CPU | Peak PHP heap | Client traffic | Queued Redis memory |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default vs v0.3.0 | +14.42% | −16.13% | −10.69% | −12.18% | −6.17% | −0.60% |
| Default vs v0.3.0, no monitored tags | +16.29% | −17.03% | −11.36% | −11.99% | −6.05% | −0.60% |
| Default vs v0.3.0, monitored | +9.70% | −14.12% | −7.52% | −17.88% | −24.04% | −0.66% |
| Default vs v0.3.0, encrypted | +12.09% | −11.40% | −10.09% | −23.68% | −4.67% | −0.49% |
| Default vs `372a675` | +0.23% | −0.15% | −0.13% | unchanged | ≈0% | ≈0% |
| Polling only vs v0.3.0 | +13.67% | −14.75% | −10.89% | −12.18% | −6.17% | −0.65% |
| Polling only vs `372a675` | +0.43% | −0.37% | −0.32% | unchanged | ≈0% | −0.04% |
| Polling only vs new default | −0.56% | +0.75% | −0.22% | unchanged | ≈0% | −0.04% |

Disabling wake-ups saved 2.56–3.20 bytes per waiting job at these batch sizes. Retained memory after completion barely changed. For unmonitored jobs, Redis processed 66 commands per job on v0.3.0, 55 on `372a675`, 53 with the new default and 49 with wake-ups off. Monitored jobs took 79, 64, 62 and 58 respectively. These counts include work inside Lua. Fewer commands did not produce proportional CPU or throughput gains. Keep the default unless the replication savings matter for your topology.

Each case used five rotated orders of v0.3.0, `1be184a`, `372a675`, this build with notifications on and this build with notifications off (`quiet`). Every build occupied each position once. The table gives the median percentage change across cases after taking each build's median within a case. Twelve cases were unmonitored and four included a monitored tag. Eight cases used encrypted commands. Fields included 256 B and 4 KiB catalog text and a 64 KiB mixed string. Monitoring cases used 4 KiB fields.

Throughput and CPU include dispatch and drain. Client traffic includes one Horizon read per job. The peak PHP figure measures the larger incremental heap peak across dispatch and drain. Redis memory sums `MEMORY USAGE ... SAMPLES 0` for queue and Horizon keys. It excludes process overhead and buffers.

The default's median throughput gain was 85.57 percentage points short of a 99.99% increase. Reducing the 7,227 client bytes per small plain PhpRedis job by 99.99% would allow less than one byte per job. The per-job protocol cannot meet that target.

## What the poll checks

The default worker makes a single `EXISTS` check inside the reservation script. A zero result proves that no delayed jobs, reservations or leases are present. In that case the script skips two sorted-set reads and a lease hash check. A polling-only worker checks the notification key in the same call so a mixed deployment still drains old tokens. If any key exists or Redis denies the command, the worker takes the normal path. No result is cached between polls.

The [store benchmark](../results/notifications-poll.csv) ran 96,000 timed iterations with both clients. The table compares the new default to the preceding build, `372a675`. Each value averages the two clients' changes in median performance. These measurements exclude Laravel dispatch, compression, Horizon and business logic.

| Queue state | Operations/s | Redis CPU per operation |
| --- | ---: | ---: |
| Empty | +3.5% | −2.4% |
| Ready job | +2.5% | −0.7% |
| Due job | −0.4% | +0.3% |
| Only future jobs | −4.8% | +3.2% |
| Only a live reservation | −1.4% | +1.1% |
| Ready job with another reservation | +1.1% | −0.4% |

An empty poll on the new default ran 113% faster than v0.3.0. Earlier work already combined migration and reservation into one call. An empty poll delivers no job. The extra existence check can cost time on queues that usually have work scheduled or in flight. Each ready, busy or due iteration includes push, poll, reservation and acknowledgement. Empty, future and reserved iterations measure the poll alone. Each case used four rotated orders of 500 iterations per client and version, after 50 warm-up iterations.

## Replication

The [immediate](../results/notifications-ready.csv) and [delayed](../results/notifications-replica.csv) runs each used 12,300 jobs. PhpRedis dispatched jobs in batches of 100 to a primary with one live replica and no monitored tags. The harness measured the application connection counters and replication offsets separately. It checked that completed job IDs, statuses and payloads matched on both Redis servers.

With notifications off, the replica received **113–116 fewer bytes per immediate job** and **60–63 fewer per delayed job** across the six matched cases compared with the new default. That saves about 114 MB per million immediate jobs per replica. Application traffic changed by at most 1.11 bytes per job.

These savings affect cross-zone traffic only when the replica is in another zone. The command to wake a worker executes inside Redis. Omitting it saves replication bytes even when application traffic barely changes. Delayed jobs can share a single batched wake-up write, while each immediate push adds its own write. The driver still replicates the job, its lease and the dashboard history.

The [IQ3 option](Encryption.md#pack-encrypted-commands) is separate from polling. On encrypted delayed jobs it reduced client traffic a further 14.0–42.7% and replication traffic 9.9–42.0% compared with IQ2 and wake-ups off. Upgrade every reader before enabling IQ3.

## Validation

The local fixture used macOS, PHP 8.5.13, Laravel 13.48, Horizon 5.52, Redis 8.2.3 with the libc allocator, PhpRedis 6.3.0 and Predis 3.8.2. Horizon runs used Zstd level 3 with a 1 KiB threshold and encrypted command compression. Raw dashboard timestamps stayed enabled. Sparse attempts, body mirroring, deferred events, pending frame reuse and receipts were off. Only labeled replica cases enabled IQ3. Timings vary on shared hosts. The tests exclude TLS, production job handlers and cross-zone latency.

Both clients passed standalone and three-primary Cluster tests, including migration of delayed jobs and expired leases in chunks, stale leases, mixed-version producers, wrong Redis types, pressure, recovery and legacy JSON rollback. The permission test verifies the migration fallback with `EXISTS` denied. Interoperability tests dispatched encrypted jobs across v0.3.0 and the current build in both directions. With each notification setting, a four-consumer test completed 400 distinct jobs, including 100 releases, with no queue keys left behind. Production latency, outages and exactly-once execution remain outside the scope of these tests.

## Reproduce

Run from the package root with Python 3.10 or later. The offline checks verify the order of every batch and its recorded driver fingerprint.

```bash
set -eu
work=$(mktemp -d)
python3 benchmarks/counters.py results/notifications.jsonl "$work/jobs.csv" --notifications
cmp results/notifications.csv "$work/jobs.csv"
python3 benchmarks/replication.py results/notifications-replica.jsonl "$work/replica.csv" --notifications
cmp results/notifications-replica.csv "$work/replica.csv"
python3 benchmarks/notifications.py results/notifications-poll.jsonl "$work/polls.csv"
cmp results/notifications-poll.csv "$work/polls.csv"
python3 benchmarks/replication.py results/notifications-ready.jsonl "$work/ready.csv" --notifications --immediate
cmp results/notifications-ready.csv "$work/ready.csv"
```

For fresh runs prepare the [locked Horizon fixture](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use the measured source with fingerprint `66bae169e3a0338e691db135e2c8ecc54856b2119da591cc050b067f8e28a2f1`. Use two disposable loopback Redis instances. The Horizon benchmark **clears database 0 and the script cache** on port 16386. The poll test uses its own database on port 16387. Set `jobs_socket` and `poll_socket` to their respective private Unix sockets.

```bash
set -eu
work=$(mktemp -d)
for ref in v0.3.0 1be184a 372a675
do
    mkdir "$work/$ref"
    git archive "$ref" src config | tar -x -C "$work/$ref"
done
run_id() {
    redis-cli -s "$1" info server | tr -d '\r' | sed -n 's/^run_id://p'
}
python3 benchmarks/notifications.py "$work/poll.jsonl" "$work/poll.csv" \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/372a675" \
    --run-id "$(run_id "$poll_socket")"
python3 benchmarks/counters.py "$work/jobs.jsonl" "$work/jobs.csv" --notifications \
    --horizon "$stock" --baseline "$work/v0.3.0" --before-delivery "$work/1be184a" \
    --previous "$work/372a675" --run-id "$(run_id "$jobs_socket")"
```

For the [disposable replication pair](Replication.md#reproduce), archive `v0.3.0` and `372a675`. In the replication command, substitute `--prior "$work/372a675" --current . --notifications --unpinned` for the older sources and CPU argument. Run a second time with fresh output paths and add `--immediate` for the ready queue comparison.
