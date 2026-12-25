# Redis memory pressure

Use `noeviction` for every Redis instance or shard holding queue or Horizon data. Evicting a ready list, sorted set or hash can remove many jobs at once. The mirror can repair an individual body when the other copy survives. It shares the same slot and cannot replace lost indexes or a whole shard.

Reserve memory for peak queue depth, delayed retries, new and legacy dashboard history, mirror copies, outstanding completion receipts and Redis persistence and replication buffers. Do not size a deployment from the compressed average alone. A batch of small or incompressible jobs, a stopped worker pool or a delayed Horizon repair task can change the memory requirement quickly.

## When Redis refuses a write

- **Pause the rollout.** Stop new traffic to the affected queue. Alert on rising memory use, OOM errors, rejected commands, evictions, queue age, quarantine counts and overdue receipts. Check every primary and the Horizon backend.
- **Reconcile before retrying.** A single dispatch can enqueue the job successfully and then fail while updating Horizon. The application can see an exception even though the job is ready. A batch can also succeed partially. Match each operation against a durable business record, outbox or idempotency key. A missing dashboard row does not prove that no job exists.
- **Restore headroom.** Add capacity or reduce competing load. Do not switch the queue to an eviction policy or delete live queue keys to free memory. With receipts enabled, even acknowledging a job can require new memory. A refused acknowledgement can lead to another delivery after the lease expires.
- **Verify both stores.** Run `php artisan id-queue:check redis --queue=orders` with the actual connection and queue. Inspect failed jobs, worker logs and scheduled receipt repair. A JSON reservation can consume an attempt before a dashboard write fails. The original Laravel driver has no ID completion receipts. A JSON job that was already deleted may leave stale dashboard history.
- **Resume gradually.** Verify a harmless dispatch, release, retry and completion, and confirm the old backlog is still draining. Check the [migration guide](Migration.md) before switching formats. Keep Predis exceptions enabled. The package rejects silent error responses because Laravel’s JSON producer can otherwise return a job ID after Redis rejected the write.

## Reproduce the pressure checks

On an isolated Linux host with Docker and the [test dependencies](../TESTING.md), run the following from the package checkout.

```sh
timeout 60 sh scripts/pressure.sh /path/to/horizon
```

The script creates one temporary Redis container with a published loopback port of 16845. It verifies the server’s run ID before changing its memory limit and removes the container on exit. Each client gets a unique prefix. The test uses PhpRedis and Predis with both queue drivers.

The harness forces OOM errors during dispatch, reservation, release, deferral, migration, quarantine, receipt creation and dashboard updates. It checks lease ownership, attempt counts, eventual dashboard repair and JSON queue membership. A separate burst of mirrored 64 KiB frames fills a real Redis memory ceiling. After restoring capacity, the harness verifies the order and bytes of every accepted frame and checks that no jobs or wakeups remain. The accepted batch size varies with Redis allocator state.

These checks cover Redis rejecting commands under `noeviction`. They do not simulate an operating-system OOM kill, loss of a primary or a partition. See the [failover checks](Failover.md) for replica promotion.
