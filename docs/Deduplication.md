# Suppressing duplicate job handlers

If a worker exits after updating a customer but before acknowledging its job, Redis can deliver the job again. `OncePerOperation` gives a retry two ways to avoid repeating that update. An atomic cache lock protects work in progress. A completion marker protects a successful return until the marker expires.

Use the middleware on jobs where you can identify a particular operation. Two intentional customer updates must have different keys. Two deliveries of the same update must share a key, even when dispatched as separate jobs.

```php
use IdQueue\Middleware\OncePerOperation;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

final class SyncCustomer implements ShouldQueue
{
    use Queueable;

    public int $timeout = 60;
    public int $tries = 20;

    public function __construct(
        public int $tenantId,
        public int $customerId,
        public int $revision,
    ) {}

    public function middleware(): array
    {
        return [
            new OncePerOperation(
                key: "sync-customer:{$this->tenantId}:{$this->customerId}:{$this->revision}",
                lockSeconds: 120,
                rememberSeconds: 86400,
                releaseAfter: 10,
                store: 'redis',
            ),
        ];
    }

    // Your existing handle() method goes here.
}
```

Put this middleware last so earlier middleware can skip or reschedule work before the lock is acquired. Jobs need Laravel’s `InteractsWithQueue` trait, included in `Illuminate\Foundation\Queue\Queueable`. Keep the key stable across application deployments and manual retries. The key is shared across job classes, queues and applications that use the same cache prefix. Include the operation name, tenant and event or revision identifier.

## Picking the settings

- `store` names a Laravel **cache store** backed by shared Redis or a database. All workers must see the same lock and completion keys. Use a dedicated cache namespace and avoid clearing it during deployments. Database stores require Laravel’s cache and lock tables.
- `lockSeconds` must exceed the longest possible handler runtime, including shutdown. If a worker dies, the next attempt has to wait for that lock to expire. A worker that exceeds this interval can overlap another worker.
- `releaseAfter` controls how long a contending job waits before trying again. Each reservation counts as an attempt. Set `tries` or `retryUntil()` to cover the lock duration, plus time for ordinary retries.
- `rememberSeconds` should cover the longest interval in which a duplicate may arrive. Budget one cache entry per distinct successful operation during this window, plus one lock per concurrent operation. At 100 distinct successes per second, a day of markers means 8.64 million entries. Enabling the middleware adds cache round trips to each attempt.

The example uses the default values. An exception, manual failure, release or explicit deletion skips the completion marker. Return normally only when the operation has succeeded. A duplicate with a completion marker is acknowledged as successful. Laravel can still advance a chain or record batch progress for that delivery. The middleware only guards the handler.

## Where duplicate effects are still possible

A process can die between committing an effect and storing the marker. A cache outage, eviction, expired marker or premature lock expiry also allows a later attempt to run again. Cache errors can fail an attempt even when its external effect already succeeded.

For a database write, enforce a unique operation ID and commit that record and the business change in **one database transaction**. For an external service that supports idempotency keys, send the same operation ID with each request and check the service’s retention period. If the service cannot deduplicate requests, reconcile ambiguous outcomes before repeating an irreversible operation.

[Back to configuration](../README.md#risks-and-rollback)
