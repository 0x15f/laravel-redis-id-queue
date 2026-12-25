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
| `:attempts` | Hash | Attempt count per ID |
| `:reserved` | Sorted set | IDs scored by reservation deadline |
| `:leases` | Hash | Token assigned at reservation |
| `:delayed` | Sorted set | IDs scored by next eligible time |
| `:notify` | List | Wakeups for blocking workers |
| `:quarantine` | Hash | Unreadable bodies indexed by internal ID |

An internal ID belongs to one dispatch. It differs from the Laravel UUID shown in Horizon. The queue and the dashboard keep separate copies of a job with independent lifetimes.

## When a worker stops

The next worker that polls after `retry_after` can move an expired reservation back to the ready list. Each new reservation has a different token. Redis checks that token on release and acknowledgement. A worker that lost its reservation can still finish an external operation. Use an application-level idempotency key for operations such as charging an invoice.

Keep `block_for` at its default of `null` or choose a finite positive interval. An indefinitely blocked worker may miss the time a delayed job becomes eligible. Each poll moves up to `migration_batch_size` jobs per sorted set (default 100). Horizon receives the bodies for those migrations. Lower the batch size if large retries cause memory spikes.

## When a job cannot be read

**Missing codec.** The worker reports the error, puts the intact job back on the delayed queue for 60 seconds and reverses the attempt increment. Restore the extension on the affected hosts and restart workers. Changing the codec on producers only changes future writes.

**Invalid queue payload.** A failed frame validation moves the body to `:quarantine`. The worker raises an exception and the job leaves normal processing. Clearing the queue preserves this hash. Restrict access to it as you would to job data. Preserve a copy before investigating and check application logs for earlier attempts. After checking for prior side effects, use the original application data to dispatch a replacement if needed. There is no automatic replay from quarantine.

**Unreadable Horizon record.** A corrupt dashboard record can cause a page or retry request to fail. Check that every reader has the required extensions and `ID_QUEUE_DASHBOARD=read` or `true` before treating a record as damaged. A missing or stale dashboard entry alone cannot tell you whether a job ran. Queue operations and Horizon writes commit separately.

## Compatibility

- The 12-byte header identifies the format version, codec, original length and CRC32. The envelope is a serialized PHP array containing arrays, scalars and null. The decoder checks size, nesting and checksum. The Laravel command stays serialized until Laravel handles the job. CRC32 detects accidental damage. Only trusted producers should have write access.
- Lua scripts update queue state atomically. PhpRedis caches script digests and falls back after `NOSCRIPT`. Predis uses `EVAL`. Bulk dispatch submits jobs individually, so an error partway through can leave some jobs queued. Inspecting a whole queue can load every matching body into memory.
- In compact mode the package changes Horizon’s metrics listener and skips monitored-tag lookups for empty tag lists. Both `read` and `true` replace the job repository and failed-event listener. Test custom bindings, retry flows and direct Redis consumers before rollout.
- The [test suite](TESTING.md) exercises a standalone Redis server. Test failover, persistence, your process manager and representative concurrency before routing production jobs.

[Configuration and rollback](README.md#risks-and-rollback)
