# Operating Redis ID queues

## What to monitor

For a queue named `catalog-v2`, the base Redis key is `idq:{catalog-v2}` after the connection prefix. The driver URL-encodes the queue name. These commands show counts without fetching job bodies. Add your application's prefix to each key.

```redis
LLEN  idq:{catalog-v2}
ZCARD idq:{catalog-v2}:delayed
ZCARD idq:{catalog-v2}:reserved
HLEN  idq:{catalog-v2}:quarantine
```

Alert on a nonzero quarantine count, repeated decoder errors, rising queue wait times and Redis memory pressure. Monitor eviction and rejected writes. One evicted hash can break every pending job in a queue. Leave room for the peak backlog, dashboard history and Redis persistence.

| Suffix | Redis type | Contents |
| --- | --- | --- |
| Base key | List | Ready IDs in FIFO order |
| `:bodies` | Hash | Internal ID to binary payload |
| `:attempts` | Hash | Attempt count per ID. With [sparse counters](docs/Counters.md), a missing field for a fresh job means zero. |
| `:reserved` | Sorted set | IDs scored by reservation deadline |
| `:leases` | Hash | Token assigned at reservation |
| `:delayed` | Sorted set | IDs scored by next eligible time |
| `:notify` | List | Wake-ups for blocking workers. [Polling-only fleets](docs/Notifications.md) can turn them off. |
| `:quarantine` | Hash | Unreadable bodies indexed by internal ID |

An internal ID belongs to one dispatch. Treat it as an opaque string. A queue can contain both 32-character hexadecimal IDs and 22-character unpadded Base64URL IDs. Both encode 16 random bytes. It differs from the Laravel UUID shown in Horizon. The queue and the dashboard keep separate copies of a job with independent lifetimes.

Use the list and sorted set counts above for depth. The attempts hash can be absent while a queue has work. Preserve the hash during maintenance. Losing it on jobs that have already run can reset retry accounting.

## Changing the stored format

Run `php artisan id-queue:check <connection>` on every reader build. Check `readable_frame_versions` for version 4 before enabling [IQ4 metadata](docs/Metadata.md#rollout) and version 5 before enabling [IQ5 defaults](docs/Defaults.md#rollout). Older workers can quarantine unknown formats. Turning a writer off leaves queued jobs, mirrors, receipts, quarantined bodies and Horizon history in their original formats. Keep compatible readers and decoders deployed until those entries are gone.

## When a worker stops

The next worker that polls after `retry_after` can move an expired reservation back to the ready list. Each new reservation has a different token. Redis checks that token on release and acknowledgement. A worker that lost its reservation can still finish an external operation. Use an application-level idempotency key for operations such as charging an invoice.

With [inline acknowledgement](docs/InlineAck.md), a successful lease removal can share a Redis script with dashboard completion. A reported error after acknowledgement means Redis has removed the job. Check the business result and Horizon history before taking any action. A disconnect may leave the outcome unknown. Never assume that a missing dashboard entry means a handler needs to run again. Receipt-backed queues keep the separate writes and repair path.

Keep `block_for` at its default of `null` or choose a finite positive interval. An indefinitely blocked worker may miss the time a delayed job becomes eligible. Each poll moves up to `migration_batch_size` jobs per sorted set (default 100). Horizon receives the bodies for those migrations. Lower the batch size if large retries cause memory spikes.

Leave `ID_QUEUE_NOTIFY=true` if **any** consumer of the same physical queue uses a positive `block_for`. The [polling rollout](docs/Notifications.md#rollout-and-rollback) explains how to change this safely. The length of `:notify` is never a reliable backlog count.

## When a job cannot be read

**Missing codec.** The worker reports the error, puts the intact job back on the delayed queue for 60 seconds and reverses the attempt increment. Restore the extension on the affected hosts and restart workers. Changing the codec on producers only changes future writes.

**Invalid queue payload.** With [mirroring](docs/Storage.md) enabled, the worker first tries to repair a missing or damaged body. A failed validation with no usable copy moves the body to `:quarantine`. The worker raises an exception and the job leaves normal processing. Clearing the queue preserves this hash. Restrict access to it as you would to job data. Preserve a copy before investigating and check application logs for earlier attempts. After checking for prior side effects, use the original application data to dispatch a replacement if needed. There is no automatic replay from quarantine.

## Reuse a pending Horizon payload

Set `ID_QUEUE_REUSE_PENDING=true` to let Redis copy the pending Horizon record’s encoded payload into the queue during dispatch. This saves one upload of the body. The queue and Horizon still own separate copies, so trimming history cannot delete queued work. Mirrored bodies and encrypted jobs use the same encoded bytes. No job changes are required.

Use this option only on a trusted standalone Redis deployment where compact Horizon storage and the queue use the same named Redis connection. Verify that the queue’s Redis user can run `EVALSHA` and `EVAL` with **both** prefixes in one call and can read the pending payload. Leave the option off if your ACLs isolate these namespaces. Test dispatch, worker processing and dashboard reads in staging. Compare [traffic and CPU](docs/Performance.md#when-to-reuse-pending-payloads) under load before enabling it for all producers.

- The copy applies to encoded bodies of 512 bytes through 1 MiB when Horizon stores the pending record first. Standard PhpRedis and Predis clients are supported. Redis Cluster, separate connection names, unsupported client configurations and bodies outside this range keep sending the body with the queue insert.
- With dashboard receipts enabled, ordinary dispatches write to the queue first and skip the copy. A raw retry can still write to Horizon first. Keep receipts enabled if you rely on them for recovery.
- An enqueue script checks the length and SHA-1 fingerprint of the pending bytes. This detects stale data in trusted storage. It provides no authentication. If the record is missing, unreadable or different, the script returns before writing and the producer sends the original bytes. If the script cache is cold, an explicit `NOSCRIPT` allows the client to send the script.
- A rejected insertion or lost reply can raise an exception. Check queue and dashboard state before retrying an ambiguous write. The two writes remain separate, and a failed dispatch can leave a pending Horizon record.

The default is `false`. To roll back, set `ID_QUEUE_REUSE_PENDING=false`. After either change, rebuild cached configuration if applicable and restart long-lived producers and workers. No data migration is needed.

## Recover interrupted Horizon updates

Enable compact storage throughout the application first. Add these options to your `horizon-id` queue connection.

```php
'required_codecs' => ['zstd'],
'mirror_bodies' => true,
'dashboard_receipts' => true,
```

Schedule a repair pass in `routes/console.php` for each queue using receipts. This example uses the README configuration.

```php
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Schedule;

Schedule::call(function () {
    Queue::connection('catalog')->repairDashboard('catalog-v2', 50);
})->everyMinute();
```

Run Laravel’s scheduler on a host with all required decoders. The acknowledgement script saves the body and outcome in `:receipts` and adds an ID to `:receipt-due`. A normal Horizon update removes both. If a worker exits between writes, the receipt becomes eligible after 60 seconds. Each pass claims a bounded batch for 60 seconds and loads one body at a time. Failed entries become eligible again.

**Changing a forwarded queue.** A Laravel 13 worker acknowledges or releases the reservation on the queue it originally polled. A change to the route affects future polls. Keep workers and the repair schedule on the old destination until all ready, delayed, reserved and receipt counts reach zero. If the old name itself now forwards elsewhere, register a stable maintenance alias to the old destination in the worker and scheduler applications. For example, use `app('queue.routes')->forward('drain-orders', 'orders-v1')`, run a worker on `drain-orders` and call `repairDashboard('drain-orders')` on the original connection. Check that the alias reaches the old Redis key before changing producer routes. A new destination cannot recover receipts stored under the old key.

Replay updates Horizon without running the handler again. Recovered failures use a placeholder if the original exception was lost. Metrics, application listeners and the Laravel failed-job database are outside this repair. An interrupted dispatch or release can leave the dashboard stale until the next reservation. Raw retries that reuse a UUID reset its dashboard record before enqueue.

Run `php artisan id-queue:check catalog --queue=catalog-v2` to monitor receipt counts, overdue entries and quarantine. A growing backlog consumes memory. Check the scheduler, logs and dashboard Redis availability. Drain receipts before disabling repair or switching to read mode.

**Unreadable Horizon record.** A corrupt dashboard record can cause a page or retry request to fail. Check that every reader has the required extensions and `ID_QUEUE_DASHBOARD=read` or `true` before treating a record as damaged. A missing or stale dashboard entry alone cannot tell you whether a job ran. Queue operations and Horizon writes commit separately.

## Compatibility

- The 12-byte header identifies the format version, codec, original length and CRC32. The envelope is a serialized PHP array containing arrays, scalars and null. The decoder checks size, nesting and checksum. The Laravel command stays serialized until Laravel handles the job. CRC32 detects accidental damage. Only trusted producers should have write access.
- Lua scripts update queue state atomically. Both clients use EVALSHA and fall back to EVAL on NOSCRIPT. Ensure ACLs permit both commands. Bulk dispatch submits jobs individually, so an error partway through can leave some jobs queued. Inspecting a whole queue can load every matching body into memory.
- In compact mode the package changes Horizon’s metrics listener and skips monitored-tag lookups for empty tag lists. Both `read` and `true` replace the job repository. The failed-event listener checks ID acknowledgements whenever Horizon is installed. Test custom bindings, retry flows and direct Redis consumers before rollout.
- The [test suite](TESTING.md) covers standalone Redis, [Redis Cluster](docs/Cluster.md) and [replica promotion](docs/Failover.md). Test failover, persistence, your process manager and representative concurrency before routing production jobs.

[Configuration and rollback](README.md#risks-and-rollback)
