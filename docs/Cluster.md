# Redis Cluster

On Laravel 13.48+ (13.x), both `redis-id` and `horizon-id` work with native Redis Cluster. The queue and Horizon can use the same cluster, separate clusters or a mix of standalone and clustered connections. A queue and its workers must agree on the backend, Redis prefix and queue name.

## Configure the connection

Add a named cluster under `redis.clusters` in `config/database.php`. The example uses PhpRedis with three local seeds. Replace the hosts and ports and supply your deployment's authentication and TLS options. Workers must be able to reach the node addresses the cluster advertises.

```php
'jobs' => [
    ['host' => '127.0.0.1', 'port' => 17400],
    ['host' => '127.0.0.1', 'port' => 17401],
    ['host' => '127.0.0.1', 'port' => 17402],
    'options' => [
        'cluster' => 'redis',
        'prefix' => 'shop:queue:',
        'serializer' => \Redis::SERIALIZER_NONE,
        'compression' => \Redis::COMPRESSION_NONE,
        'command_retries' => 0,
    ],
],
```

For Predis, set `database.redis.client` to `predis`, keep `'cluster' => 'redis'` and omit the two PhpRedis constants. Client-side sharding is unsupported. Use database 0 only. Give the cluster a distinct connection name so a standalone connection with the same name cannot take precedence.

Point your [queue connection](../README.md#configure-a-queue) at `jobs` by setting `'connection' => 'jobs'` in `config/queue.php`. Use the ordinary queue name, such as `catalog-v2`. If Horizon also needs to store its records on this cluster, set these top-level options in `config/horizon.php`.

```php
'use' => 'jobs',
'prefix' => '{shop-horizon}:',
```

Horizon 5.52.0 adds a hash tag automatically if the prefix lacks one. The compact repository checks the actual prefix before writing. Changing an existing Horizon prefix or switching backends starts a separate history. Drain old queues on their current connection before retiring workers.

## Slot placement and capacity

- **One queue per hash tag.** The driver generates `shop:queue:idq:{catalog-v2}`, `shop:queue:idq:{catalog-v2}:bodies` and related keys. Redis uses the bytes inside the first nonempty brace pair to route a command. Leave braces out of the queue connection prefix so different queues can use different primaries. A single hot queue stays on one primary.
- **One slot per Horizon prefix.** Job IDs, indexes, tags and metrics share this slot. Size the owning primary for the dashboard write rate and retained history. Horizon updates and queue transitions remain separate operations.
- **Mirrors share the queue slot.** A second body hash can repair damage to the first hash. Both copies can disappear together if a primary loses data. Plan for replicas, persistence, no eviction and enough headroom on each primary. Replication lag can still lose an acknowledged write during failover.
- **Inspection visits all primaries.** Queue-wide totals and job listings use SCAN on each primary. They can be expensive and are approximate during concurrent writes or slot migration. Prefer checking a single named queue on hot paths.

PhpRedis and Predis send EVALSHA to the primary owning the keys and fall back to EVAL on NOSCRIPT. Check that Redis ACLs permit EVALSHA and EVAL before upgrading. Avoid automatic retries of ambiguous writes after network errors. A disconnected producer may have dispatched a job successfully even if it received no reply.

## Test coverage

[Cluster tests](../tests/cluster.php) use three local primaries with PhpRedis and Predis. They exercise dispatch, reservation, retries, queue discovery, completion and compact Horizon reads across slots. The [failover suite](Failover.md) adds a replica per primary and tests both planned promotion and primary loss. Check your provider's failover behavior, TLS, ACLs and resharding in staging.
