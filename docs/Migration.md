# Move an existing Redis queue without rewriting jobs

Use the same Laravel connection name, Redis endpoint, database, prefix and queue name throughout the change. Producers write one format at a time. Workers can poll both stores. A job never moves between them. The worker releases or acknowledges it through the driver that reserved it.

For example, an existing `redis` queue connection serving `orders` should still be called `redis`. Keep the current application encryption keys and job classes available. Laravel must be able to decrypt and deserialize jobs already in flight.

| `migration` | New jobs | Worker reads |
| --- | --- | --- |
| `legacy` | Laravel Redis JSON | Laravel JSON and ID queues |
| `id` | ID queue | Laravel JSON and ID queues |
| `off` (default) | ID queue | ID queue only |

The worker alternates which store it polls first. A delayed or expired job is migrated by its original driver. FIFO order holds within a ready list. There is no combined FIFO order across both lists. For strictly ordered workloads, pause producers and drain the old queue before switching.

## Deploy readers first

1. Check that your existing queue Redis connection has no client serializer or compression. Keep cache compression separate. Back up the configuration and verify that workers can still run the previous application release.
2. Install the package everywhere, including workers, producers, web servers and scheduled commands. Start with `ID_QUEUE_DASHBOARD=read` on every process sharing the Horizon namespace.
3. Change the existing entry in `config/queue.php`. Preserve its existing Redis connection, queue name, retry interval, transaction settings and any other application-specific options. Use `redis-id` if you do not use Horizon.

```php
'redis' => [
    'driver' => 'horizon-id',
    'connection' => 'default',
    'queue' => 'orders',
    'retry_after' => 90,
    'block_for' => null,
    'migration' => env('ORDERS_MIGRATION', 'legacy'),
    'codec' => 'zstd',
    'required_codecs' => ['zstd'],
],
```

4. Refresh configuration with `php artisan config:cache` if you cache it. Restart Horizon with `php artisan horizon:terminate` under a process manager or use `php artisan queue:restart` for standard workers. Restart long-running producers too. Repeat this on each configuration change.
5. Run `php artisan id-queue:check redis --queue=orders` on every type of host. Check the migration mode, configured codecs, both backlogs and any quarantined jobs. Dispatch a harmless job through the existing connection. Verify the handler, Horizon detail page, release and retry paths.

Keep `block_for` at `null` while reading both stores. A worker blocked on one list would miss jobs on the other. Clearing queues is disabled during migration. Keep the worker timeout shorter than `retry_after`. JSON jobs retain Laravel’s reservation semantics until they drain.

## Switch writers

Set `ORDERS_MIGRATION=id` for one group of producers. After the canary completes, check failures, wait times, Redis memory, CPU, network traffic and duplicates against the previous deployment. Switch remaining producers and workers once those measurements are acceptable. Include scheduled commands and tools that retry failed jobs. The separate [compact dashboard setting](../README.md#compact-horizon-storage) can stay in read mode throughout.

Once every JSON writer has stopped, check **each queue** on the connection.

```sh
php artisan id-queue:check redis --queue=orders --require-empty=legacy
```

A nonzero exit indicates a configuration or connection error, a remaining legacy backlog, quarantined jobs or overdue receipts. The command does not reserve work. It reads ready, delayed and reserved counts atomically **within each format**. A zero count is a snapshot. Check again after the longest retry interval and confirm that scheduled and infrequent producers have switched. Keep dual reads while delayed jobs remain. Set `ORDERS_MIGRATION=off` only after this check passes everywhere.

## Roll back

1. Switch all writers and workers to `legacy`. New work returns to JSON and workers keep draining ID jobs. Leave compact readers, installed codecs and scheduled receipt repair in place.
2. Check `php artisan id-queue:check redis --queue=orders --require-empty=id` for each queue. Resolve remaining ID reservations, delays, quarantine entries and completion receipts. Keep the old connection name available for failed job retries.
3. After ID queues drain, disable `dashboard_receipts` and return to `ID_QUEUE_DASHBOARD=read`. Restore the stock queue driver. Keep the package and codecs until compact history expires, including monitored and failed records. Then you can disable the dashboard integration.

Never resend an entire backlog to perform a rollback. If dispatch loses its reply, reconcile the business operation before retrying. For non-repeatable effects, use [idempotency at the destination](Deduplication.md).
