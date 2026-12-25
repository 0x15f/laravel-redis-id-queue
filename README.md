# Laravel Redis ID Queue

[![CI](https://github.com/0x15f/laravel-redis-id-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/0x15f/laravel-redis-id-queue/actions/workflows/ci.yml)
[![Packagist](https://img.shields.io/packagist/v/0x15f/laravel-redis-id-queue)](https://packagist.org/packages/0x15f/laravel-redis-id-queue)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE.md)

A Redis queue driver for Laravel that moves IDs through lists and sorted sets. A worker receives the binary body once and acknowledges it with a short ID and a lease token. Optional compact Horizon storage keeps completed jobs inspectable without rewriting the serialized command on each state change.

**Experimental.** Tested with Laravel Framework 13.48.0, Horizon 5.52.0, PHP 8.4.29, PhpRedis 6.3.0, Predis 3.8.2 and standalone Redis 8.12.2. No framework patch is required. Start on an isolated queue and verify your workload before production use.

## Benchmark

In the 64 KiB synthetic catalog test, the Zstd driver transferred **93.4% fewer Redis protocol bytes** than stock Horizon. The comparison includes enqueue, processing, dashboard writes and one dashboard read per job, with no monitored tags. Mixed data saved 74.6% and pseudorandom Base64 saved 57.5% in the size matrix. These are loopback results. PHP CPU on dashboard reads rose as workers saved bandwidth.

[Read the benchmark](BENCHMARK.md) · [Download the offline calculator](https://raw.githubusercontent.com/0x15f/laravel-redis-id-queue/main/results/explore.html) · [Reproduce the measurements](TESTING.md)

## Installation

```sh
composer require 0x15f/laravel-redis-id-queue:^0.1
```

Laravel discovers the provider. Use a dedicated Redis connection named `queue_raw` in `config/database.php`. Its transport must have automatic compression and serialization disabled. Cache connections can keep their own compression. Use a raw connection for Horizon’s `use` setting as well when enabling compact dashboard storage.

```php
// config/queue.php inside connections
'catalog_ids' => [
    'driver' => 'horizon-id', // 'redis-id' for plain Laravel
    'connection' => 'queue_raw',
    'queue' => 'catalog-v2',
    'codec' => 'zstd', // 'zstd', 'lz4' or 'none'
    'threshold' => 1024,
    'retry_after' => 90,
    'migration_batch_size' => 100,
    'block_for' => null,
    'after_commit' => true,
],
```

Assign a separate Horizon supervisor to connection `catalog_ids`, queue `catalog-v2`. For a plain Laravel worker, use `redis-id` and run `php artisan queue:work catalog_ids --queue=catalog-v2 --timeout=60`. Keep worker timeouts below the lease duration and choose a finite blocking interval or null.

```php
SyncCatalog::dispatch($productId)->onConnection('catalog_ids')->onQueue('catalog-v2');
```

## Enable compact Horizon storage

| ID_QUEUE_DASHBOARD | Behavior |
|---|---|
| `false` (default) | Stock Horizon JSON repository. Cannot read compact dashboard records. |
| `read` | Read both binary frames and stock JSON. Write JSON dashboard records. |
| `true` | Read both formats and write compact dashboard payloads for `horizon-id`. |

1. Install the package and required codecs on **every** producer, worker, web, scheduler and CLI instance sharing the Horizon namespace. Start with `ID_QUEUE_DASHBOARD=read`. Refresh cached configuration and restart long-running processes.
2. Once every reader is upgraded, enable `ID_QUEUE_DASHBOARD=true` on the canary. The queue and Horizon store independent copies of the same encoded frame with separate lifetimes. State changes update metadata and attempt counts. Horizon APIs expand the payload back to JSON. Existing JSON records stay readable.
3. To roll back compact writes, return to `read`. Keep binary readers and codecs until all retained, monitored and failed records in that format are gone. Setting `codec` to `none` only disables new compression. Even uncompressed ID frames use the binary format.
4. For a queue rollback, route new work to the previous connection and keep ID workers draining delayed jobs, retries and reservations. Namespaces are separate. Never dual-dispatch non-idempotent work.

Enabling compact storage replaces the Horizon job repository binding, batches the two runtime counters using Horizon’s averaging logic, and skips Redis tag lookups for empty tag lists. Applications with custom Horizon bindings or consumers that read raw Redis hashes must check compatibility before enabling it.

## Codecs

Zstd uses a disconnected PhpRedis instance configured for level 3. The extension must include Zstd and native compression helpers, even with Predis transport. LZ4 uses raw block functions from ext-lz4. Every reader needs the codecs used by current and retained frames. At the default threshold, serialized envelopes below 1 KiB skip compression. The codec keeps the compressed frame only if it saves at least 5% including the header. Encrypted Laravel object commands bypass compression.

## Redis layout

All keys share the base `idq:{<URL-encoded queue name>}`, in addition to the application's Redis prefix. A plain set cannot preserve FIFO ordering.

| Suffix | Redis type | Purpose |
|---|---|---|
| Base key | List | FIFO internal job IDs |
| `:bodies` | Hash | Internal ID to versioned binary frame |
| `:attempts` | Hash | Reservation count, incremented atomically |
| `:reserved` | Sorted set | Job ID scored by lease deadline |
| `:leases` | Hash | Fresh random token on every reservation |
| `:delayed` | Sorted set | Job ID scored by next eligible time |
| `:notify` | List | Wake blocking workers |
| `:quarantine` | Hash | Unreadable bodies preserved for investigation |

The 12-byte frame header holds magic bytes, version, codec, original length and CRC32. The payload is a serialized array of scalars, nulls and arrays, compressed directly as bytes when eligible. The decoder disables object creation in the envelope and checks length, CRC and nesting. The Laravel command remains opaque until normal job handling. The limit is 32 MiB before compression. Jobs and metadata must still satisfy Laravel's API constraints. Use a trusted, access-controlled queue. A CRC detects accidental corruption and does not authenticate data.

## Operating limits

- Use a trusted standalone Redis instance with a no-eviction policy, adequate headroom and appropriate persistence. Redis Cluster is unsupported. A lost hash can affect many jobs. Delivery is at least once. Handlers must tolerate duplicates.
- Lua scripts atomically update queue state. PhpRedis uses cached script digests with fallback after NOSCRIPT. Predis uses EVAL. A stale lease cannot acknowledge a newer reservation. Queue operations and Horizon updates are separate writes. Crashes may leave stale dashboard state.
- Unreadable queue frames move to quarantine and raise an error. Clearing the queue preserves quarantine. Monitor it and plan manual recovery. A missing decoder defers the intact job by 60 seconds without consuming the attempt. A damaged dashboard record may fail the page that reads it.
- Inspecting a whole queue loads matching bodies. Bulk dispatch submits jobs individually, so partial success is possible. Delayed job migration returns bodies for Horizon listeners. Keep batches bounded. The stock JSON migration method is unsupported.
- Failover, sustained load, supervisor fleets and network billing require deployment-specific verification. Review Horizon internals before upgrades. See [testing](TESTING.md) for the coverage and environment.

## Releases

Use Conventional Commits. Release Please proposes a version and changelog on the main branch. After the release pull request merges, the workflow checks the commit, builds the tagged archive, attaches SHA-256 checksums and publishes the GitHub release.

[MIT license](LICENSE.md)
