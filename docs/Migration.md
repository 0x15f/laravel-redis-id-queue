# Migrating Laravel Redis queues

The automatic rollout uses the same connection names, Redis database, queue names and application prefix as the stock driver. Existing `queues:*` lists and sorted sets belong to Laravel. New jobs use `idq:*`. Workers let each driver release and acknowledge its own reservations. No backfill, dual dispatch or data conversion is necessary.

## Redis connection options

The queue uses Lua to change membership and update leases atomically. Both the queue connection and the Redis connection named by Horizon’s `use` setting need raw values. If you enable PhpRedis compression or serialization globally for cache traffic, override those options on the named queue and Horizon connections in `config/database.php`. Keep the same endpoint, authentication, TLS, prefix and database.

```php
// In the Redis connection used by the queue, alongside host, port and database
'options' => [
    'compression' => \Redis::COMPRESSION_NONE,
    'serializer' => \Redis::SERIALIZER_NONE,
    'command_retries' => 0,
],
```

If the same named connection handles a compressed cache, give the queue a dedicated connection pointing at the same Redis database and prefix. Leave the cache connection untouched. Predis must throw exceptions on Redis failures. Use [these settings](Cluster.md) for native Redis Cluster.

**Planning to pack encrypted jobs?** Keep `ID_QUEUE_PACK_ENCRYPTED=false` during a mixed-version deployment. [Upgrade every reader before enabling IQ3](Encryption.md#deploy-readers-first). v0.3.0 workers can quarantine IQ3 entries. Leave compatible readers in service during rollback until both queues and retained history are clear.

## Rollout stages

| `ID_QUEUE_MODE` | Producers write | Workers read | Default Horizon behavior |
| --- | --- | --- | --- |
| `off` | Original driver | Original driver | Stock unless manually configured |
| `legacy` | Laravel JSON | JSON and ID | Reads both, writes JSON |
| `id` | IDs | JSON and ID | Reads both, writes compact ID job history |
| `only` | IDs | IDs | Reads both, writes compact ID job history |

The package selects `horizon-id` when Horizon’s provider is registered and `redis-id` otherwise. Use the same providers across applications sharing a queue. If applications differ, configure the drivers explicitly. The rollout preserves queue routing, Redis connections, retry intervals and transaction settings. Dual readers use nonblocking polling so neither list can starve the other. Indefinite blocking is disabled and unbounded migration batches default to 100. A finite positive lease is required. Connections with an explicit retry_after of null must set a lease before enabling migration. Keep all worker timeouts below `retry_after`.

### Deploy and verify

1. Install the package and decoders on every reader, including dashboard hosts. For upgrades from v0.2, **finish upgrading all readers before enabling encrypted compression**. An older worker cannot decode the new frame and can quarantine it.
2. Start with `ID_QUEUE_MODE=legacy`. Use `ID_QUEUE_COMPRESS_ENCRYPTED=true` for [eligible workloads](Encryption.md). The setting affects new ID writes. Keep `ID_QUEUE_DASHBOARD=auto` unless you need an explicit override.
3. Refresh cached configuration with `php artisan config:cache` if applicable. Restart Horizon or queue workers under a process manager, plus long-lived web and producer processes. Repeat with each change. Run `php artisan id-queue:check redis --queue=orders` on each host type.
4. Send one harmless job using your existing dispatch path. Verify execution, dashboard details, release and retry. Switch writers to `ID_QUEUE_MODE=id`. Confirm old and new jobs both finish. Watch job age, failure rate, duplicate effects, memory headroom and Redis bytes by direction.
5. Stop every old producer, including periodic commands. Run `php artisan id-queue:check redis --queue=orders --require-empty=legacy` for each queue. It checks ready, delayed and reserved jobs atomically within each format. A zero is a snapshot. Check again after the longest retry interval and verify infrequent producers have switched. Only then select `ID_QUEUE_MODE=only`.

The two ready lists are polled alternately. For strictly ordered workloads, pause producers and drain the old queue before switching. During dual reads the driver refuses queue clearing. Legacy JSON jobs keep Laravel’s own reservation and retry behavior until they drain.

## Roll back

1. Stop new ID writes by selecting `legacy`. Keep dual readers, unchanged queue routing and all decoders. If you enabled receipts, **keep `ID_QUEUE_DASHBOARD=true` and receipt repair active** during this step until outstanding receipts drain.
2. Use `php artisan id-queue:check redis --queue=orders --require-empty=id` on each queue. Resolve outstanding reservations, delayed jobs, quarantine entries and receipts before retiring workers. Check the business operation before resending a job whose dispatch result was uncertain.
3. Disable receipt creation and the scheduled repair only after the backlog clears. Switch to `ID_QUEUE_MODE=off` with `ID_QUEUE_DASHBOARD=read` while binary records remain. Keep the package, application keys and codecs installed until retained history expires, including failed and monitored jobs. Then the dashboard can return to stock.

## Manual configuration

Leave global mode off to manage individual entries in `config/queue.php`. Use an existing connection name for an in-place transition.

```php
'redis' => [
    'driver' => 'horizon-id', // redis-id for standard Laravel workers
    'connection' => 'default',
    'queue' => 'orders',
    'retry_after' => 90,
    'block_for' => null,
    'migration' => env('ORDERS_MIGRATION', 'legacy'),
    'codec' => 'zstd',
    'threshold' => 1024,
    'required_codecs' => ['zstd'],
    'compress_encrypted' => true,
    'exclude_encrypted' => [App\Jobs\ProcessPrivateForm::class],
],
```

Manual `migration` accepts `legacy` for JSON writes with dual reads, `id` for ID writes with dual reads, and `off` for ID-only operation. The manual `off` setting has a different purpose from disabling global activation. Use `ID_QUEUE_DASHBOARD=read` first, then `true` once all readers are ready. Keep existing application-specific settings such as `after_commit`. If you switch codecs, list all retained codecs under `required_codecs` until old history and jobs expire.
