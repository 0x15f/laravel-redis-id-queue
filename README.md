# Laravel Redis ID Queue

[![Tests](https://github.com/0x15f/laravel-redis-id-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/0x15f/laravel-redis-id-queue/actions/workflows/ci.yml)
[![Latest version](https://img.shields.io/packagist/v/0x15f/laravel-redis-id-queue)](https://packagist.org/packages/0x15f/laravel-redis-id-queue)
[![License](https://img.shields.io/packagist/l/0x15f/laravel-redis-id-queue)](LICENSE.md)

Reduce Redis traffic for Laravel queues that carry large jobs. The driver stores each job body in a Redis hash, moves its ID through the queue, and optionally compresses the body with Zstd or LZ4. You can keep using Horizon to inspect, monitor and retry jobs.

**Laravel ^13.48 · PHP ^8.3 · Standalone Redis or [Redis Cluster](docs/Cluster.md)**

Already running Laravel Redis queues? [Switch an existing queue in place](docs/Migration.md) while workers continue to process JSON jobs. The default configuration only reads ID queues.

## Why IDs?

For a job that succeeds on its first attempt, Laravel’s Redis driver transfers the full payload four times. Horizon adds its own traffic.

| Operation | Laravel Redis | Redis ID Queue |
| --- | --- | --- |
| Dispatch | Send the JSON payload | Send the binary payload and ID |
| Reserve | Receive the original payload and a copy with the attempt count incremented | Receive one payload, its ID and the attempt count |
| Acknowledge | Send the reserved payload back to remove it | Send the ID and lease token |

Horizon keeps its own copy so you can still inspect the job after it leaves the queue. With [compact storage](#compact-horizon-storage), Horizon saves the encoded body once and updates the status and attempts separately. Laravel events and Horizon’s API still expose JSON.

## Is it worth switching?

If you send product snapshots, webhook batches or import rows across availability zones, start by measuring those queues. If your jobs only carry a model ID, the extra Redis keys and per-job bookkeeping can cost more memory than they save. For encrypted jobs, [compress selected fields before Laravel encrypts the command](docs/Encryption.md).

The [v0.1.0 benchmark](BENCHMARK.md) used **64 KiB of synthetic product data per job**, Horizon enabled and no monitored tags.

| Driver | Redis traffic/job | Saved | Jobs/s | Retained Redis memory/job |
| --- | ---: | ---: | ---: | ---: |
| Laravel + Horizon | 527.9 KiB | — | 389 | 80.8 KiB |
| IDs, no compression | 261.8 KiB | 50.4% | 654 | 80.4 KiB |
| IDs, Zstd level 3 | **34.6 KiB** | **93.4%** | 841 | **8.9 KiB** |
| IDs, LZ4 | 59.3 KiB | 88.8% | **998** | 16.7 KiB |

Zstd saved the most bandwidth. LZ4 processed the most jobs per second. With Zstd, PHP CPU time for dispatch and processing fell from 1,629 to 911 µs/job, but reading a job in Horizon took more PHP CPU time, up from 143 to 243 µs.

These are medians of five 240-job runs on loopback. Traffic includes dispatch, processing, compact dashboard writes for the ID drivers and one full dashboard read per job. Throughput excludes that read. At the same size, Zstd saved **74.6%** on mixed data and **57.5%** on pseudorandom Base64. Redis byte counts exclude TLS, replication and network headers.

In a [separate 4,800-job test](docs/Overhead.md), Zstd with mirrored bodies and Horizon recovery saved **93.3%** of Redis traffic. Those safeguards added 377 bytes of traffic per job and raised queued Redis memory from 17.5 to 25.8 KiB/job. This excludes replication and persistence.

[Full benchmark by size and tag count](BENCHMARK.md) · [Offline bandwidth calculator](https://raw.githubusercontent.com/0x15f/laravel-redis-id-queue/main/results/explore.html) · [Run the tests and benchmarks](TESTING.md)

## Installation

```sh
composer require "0x15f/laravel-redis-id-queue:^0.2"
```

Laravel discovers both queue drivers automatically. Use `horizon-id` with Horizon or `redis-id` with a standard Laravel worker. The Horizon integration was tested against **5.52.0**. Check compatibility before upgrading Horizon, especially if you replace any of its repositories or listeners.

| `codec` | Required on producers and readers |
| --- | --- |
| `zstd` (default) | PhpRedis built with Zstd and the `_compress` and `_uncompress` methods, even if you connect through Predis |
| `lz4` | ext-lz4 with `lz4_compress_raw` and `lz4_uncompress_raw` |
| `none` | No compression extension. The driver still uses its binary format. |

The driver tries compression at 1,024 bytes by default and keeps the result only if it saves at least 5% including the header. The serialized job must fit in 32 MiB before compression.

## Configure a queue

Add a Redis connection under `redis` in `config/database.php`. This PhpRedis example overrides global serializer and compression options for the queue only. Your cache can keep its existing settings.

```php
'queue_raw' => [
    'host' => env('REDIS_HOST', '127.0.0.1'),
    'username' => env('REDIS_USERNAME'),
    'password' => env('REDIS_PASSWORD'),
    'port' => env('REDIS_PORT', 6379),
    'database' => env('REDIS_DB', 0),
    'options' => [
        'serializer' => \Redis::SERIALIZER_NONE,
        'compression' => \Redis::COMPRESSION_NONE,
    ],
],
```

Add a new entry under `connections` in `config/queue.php`. Existing Redis jobs stay on their original queues.

```php
'catalog' => [
    'driver' => 'horizon-id',
    'connection' => 'queue_raw',
    'queue' => 'catalog-v2',
    'codec' => 'zstd',
    'threshold' => 1024,
    'required_codecs' => ['zstd'],
    'retry_after' => 90,
    'after_commit' => true,
],
```

In `config/horizon.php`, add a supervisor under the environment where you want it to run, such as `environments.production`. Keep the worker timeout shorter than `retry_after`.

```php
'supervisor-catalog' => [
    'connection' => 'catalog',
    'queue' => ['catalog-v2'],
    'balance' => 'auto',
    'maxProcesses' => 2,
    'timeout' => 60,
],
```

Start Horizon with `php artisan horizon` or restart it under your process manager. Dispatch a job to the new connection using Laravel’s usual API.

```php
SyncCatalog::dispatch($products)->onConnection('catalog');
```

**Without Horizon**, set `driver` to `redis-id`, skip the supervisor and run `php artisan queue:work catalog --queue=catalog-v2 --timeout=60`.

## Switch an existing queue

Keep the current connection name, queue name, Redis database and prefix. Change the driver to `horizon-id` or `redis-id` and set `block_for` to `null`. The [migration guide](docs/Migration.md) covers deployment order and rollback.

| `migration` | Workers read | Producers write |
| --- | --- | --- |
| `legacy` | Laravel JSON and ID jobs | Laravel JSON |
| `id` | Laravel JSON and ID jobs | ID jobs |
| `off` (default) | ID jobs | ID jobs |

Deploy `legacy` everywhere first. Then switch producers to `id`. Each dispatch writes once. Workers alternate between the two lists, so ordering across them can change. Stop old producers and check each queue before switching to `off`.

```sh
php artisan id-queue:check redis --queue=orders --require-empty=legacy
```

The command exits nonzero if JSON jobs remain ready, delayed or reserved. It also checks configured codecs, quarantine and overdue dashboard receipts.

## Compact Horizon storage

By default, Horizon continues to store JSON. To compress dashboard history too, check that the Redis connection named by `use` in `config/horizon.php` has client serialization and compression disabled. You can use `'use' => 'queue_raw'` if it points to the same Redis database. Preserve your Horizon prefix to keep existing history visible.

1. Set `ID_QUEUE_DASHBOARD=read` on **every app sharing the Horizon prefix**, including web, CLI, scheduler and worker processes. This lets them read JSON and binary records while continuing to write JSON.
2. Refresh cached configuration and restart long-running processes. Check that an existing job still opens in Horizon.
3. Set `ID_QUEUE_DASHBOARD=true` and repeat the refresh and restart. New `horizon-id` jobs now use compact storage. Dispatch a test job, inspect it in Horizon and verify a failed job can be retried.

Both modes replace Horizon’s job repository. Tools that read Redis hashes directly must handle binary payloads. The default `false` mode cannot read them.

## Risks and rollback

| Risk | Available protection | Remaining risk |
| --- | --- | --- |
| Worker timeout | A fresh token prevents stale acknowledgements, releases and failure callbacks. [OncePerOperation](docs/Deduplication.md) locks a business operation and remembers success. | A worker can die after an external effect and before recording it. Use a unique constraint or provider idempotency key at the destination. |
| Missing or damaged job | [`mirror_bodies`](docs/Storage.md) lets workers recover the body from a second Redis hash. | Both copies share one slot. A lost shard or an evicted list can still lose work. Use persistence, replicas and `noeviction`. |
| Missing decoder | `required_codecs` tests native round trips when the connection opens. Otherwise the worker defers affected jobs for 60 seconds without consuming an attempt. | Every process reading retained records needs the codecs. |
| Crash after acknowledgement | [`dashboard_receipts`](OPERATIONS.md#recover-interrupted-horizon-updates) records the outcome in the acknowledgement script. A scheduled task repairs Horizon. | Replay restores job state. It cannot recover a lost stack trace or every metric. |
| Redis Cluster failover | The driver [refreshes stale connections](docs/Failover.md) and retries selected dashboard reads once. | A lost reply leaves write outcomes uncertain. Asynchronous replication can lose recent writes. |

To roll back, switch writes to `legacy` and drain ID jobs. Keep dashboard readers and codecs installed until compact history expires. Follow the [rollback checklist](docs/Migration.md#roll-back) before reverting drivers.

The package is pre-1.0. Test the rollout with representative jobs and your Redis topology before switching production traffic.

[Operations guide](OPERATIONS.md) · [Report an issue](https://github.com/0x15f/laravel-redis-id-queue/issues) · [MIT license](LICENSE.md)
