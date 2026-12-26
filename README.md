# Laravel Redis ID Queue

[![CI](https://github.com/0x15f/laravel-redis-id-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/0x15f/laravel-redis-id-queue/actions/workflows/ci.yml)
[![Packagist](https://img.shields.io/packagist/v/0x15f/laravel-redis-id-queue)](https://packagist.org/packages/0x15f/laravel-redis-id-queue)
[![License](https://img.shields.io/packagist/l/0x15f/laravel-redis-id-queue)](LICENSE.md)

Compress Laravel Redis jobs and Horizon history without changing your jobs, dispatch calls, queue names or supervisors. The driver supports Zstd level 3, LZ4 and uncompressed ID queues. Laravel’s `ShouldBeEncrypted` jobs can opt into compression through configuration.

## Why use it?

A successful job normally transfers its full payload four times between Laravel and Redis. Horizon adds more traffic as the job moves between states. This matters when workers and Redis sit in different availability zones and a job carries product snapshots, webhook batches or import rows.

| Operation | Laravel Redis | Redis ID Queue |
| --- | --- | --- |
| Dispatch | Send JSON | Send one encoded body and its ID |
| Reserve | Receive the original and reserved payloads | Receive one body, its ID and attempt count |
| Acknowledge | Return the reserved payload | Send the ID and lease token |
| Inspect in Horizon | Read stored JSON | Read compact history and expand it for the API |

The body stays in a Redis hash. Ready, delayed and reserved queues move IDs. Horizon retains its own encoded copy so you can inspect completed jobs after the worker deletes the queue entry.

In the [original size and tag benchmarks](BENCHMARK.md), 64 KiB synthetic catalog jobs used **93.4% less Redis traffic** with Zstd and compact Horizon storage. Mixed data saved 74.6% and pseudorandom Base64 saved 57.5%. These figures include a full dashboard read per job. They exclude TLS, replication and network headers.

Small jobs containing only a model ID can use **more Redis memory** because of the extra bookkeeping. For large backlogs, [sparse attempt counters](docs/Counters.md) let Redis wait until the first reservation to allocate the counter. The setting is off by default. Upgrade readers and queue inspection tools first.

Encrypted compression adds CPU work on dispatch, reservation and dashboard reads. See the [encrypted-job measurements](docs/EncryptedBenchmarks.md), [command encoding costs](docs/CommandEncoding.md) and [cost of recovery options](docs/Overhead.md) before sizing workers and Redis.

**Small jobs** can use [IQ5](docs/Defaults.md) to store a matching UUID and ID once and omit standard handler settings. [IQ4](docs/Metadata.md) removes field names alone. Custom payloads and log context can cause a fallback. **Upgrade every reader before enabling either format.**

**Already encrypting jobs?** The optional [IQ3 format](docs/Encryption.md#pack-encrypted-commands) removes Base64 overhead from the command in Redis and compact Horizon history. With Zstd level 3 enabled in both runs, packing alone [reduced median traffic by 39.4%](docs/PackedBenchmarks.md). It also helps [without compressing plaintext](docs/PackOnly.md). PHP CPU increased slightly at the median. **Keep packing off until every reader supports IQ3.** Older workers can quarantine these jobs.

**Large jobs on PHP 8.4+** can [defer Laravel dispatch JSON](docs/LazyDispatch.md) and [defer Horizon event JSON](docs/Worker.md) independently. Both settings help when listeners only need metadata. Leave them off if listeners routinely read the full JSON or cast event or payload objects to arrays. The Redis data format stays the same.

**Horizon tags** can add a Redis round trip even when none match the job. On Horizon 5.52.0 with compact history and inline push enabled, producers can [check tags during enqueue](docs/PushMembership.md). This works with an empty watch list and with up to 16 short job tags when monitoring is active. Matching jobs still update Horizon’s tag indexes. The [completion script](docs/Completion.md) checks Redis again, so monitoring changes can take effect while a job runs.

**Short jobs** can save a Redis round trip by [writing metrics with completion](docs/InlineMetrics.md), including jobs without tags. This samples the job timer before the dashboard write. Leave it off if your alerts or worker scaling depend on the existing runtime measurements.

**Workers on standalone Redis** can [acknowledge the lease and complete Horizon history together](docs/InlineAck.md). This saves another round trip on eligible successful jobs, including encrypted jobs. Use a stable shared database. A dashboard error can still leave a completed job with missing indexes or metrics. Keep receipts enabled if you need terminal history repair.

**Long-lived producers** can [send the job body once](docs/InlinePush.md) for both immediate and [delayed jobs](docs/DelayedPush.md) when the queue and compact Horizon history share a standalone Redis database. Redis still stores two copies. The first push on each Horizon client needs an extra write, so measure short requests separately. Leave this off for dynamic database routing.

**Batches of delayed jobs** can [defer full Horizon payloads](docs/LazyMigrations.md) to reduce worker memory on PHP 8.4+ with the stock migration listener. Separately, [reusing frames across reservations](docs/MigrationWindow.md) cut median worker traffic by 29% and raised peak worker heap by 17% in a single-worker test. Leave frame reuse off when jobs run slowly or many workers compete for the same queue.

See [small jobs and payload hooks](docs/SmallDispatch.md), [dispatch event encoding](docs/DispatchJson.md), [PHP attributes and magic getters](docs/Attributes.md), [dispatch costs](docs/DispatchCost.md) and [successful jobs and replication](docs/Success.md) for other workloads. The [migration benchmarks](docs/Reservations.md), [compression thresholds](docs/Thresholds.md) and [validation report](docs/Validation.md) cover delayed jobs, small payloads and failover.

## Requirements

| Component | Supported configuration |
| --- | --- |
| Laravel | 12.78+ on 12.x or 13.48+ on 13.x, PHP 8.3+ |
| Horizon | Optional, 5.52+ on 5.x. Tested on 5.52.0 |
| Redis | Standalone on both Laravel versions. [Native Redis Cluster](docs/Cluster.md) on Laravel 13.48+ |
| Client | PhpRedis or Predis. Integration tests use PhpRedis 6.3 and Predis 3.8 |
| Zstd | PhpRedis compiled with Zstd and the native compression helpers, including when using Predis |
| LZ4 | ext-lz4 with raw block functions |

Use a trusted Redis instance with persistence, sufficient memory and `noeviction`. Disable automatic client compression and serialization on the queue and Horizon connections. Cache connections can keep their own settings. See [Redis connection options](docs/Migration.md#redis-connection-options).

## Switch existing queues

```sh
composer require 0x15f/laravel-redis-id-queue
```

Installation leaves existing queues alone. Laravel discovers the service provider. The steps below apply to **all Redis queue connections**. Other drivers keep their existing configuration.

**Check integrations before enabling dual reads.** Even in `legacy` mode, the driver name changes and `getQueue()` returns the ID queue key. Code that scans raw `queues:*` members for job metadata or filters on the `redis` driver needs to handle both layouts. The two migration modes also disable blocking pops. Check idle worker CPU and polling frequency before expanding the rollout.

### 1. Deploy readers everywhere

```dotenv
ID_QUEUE_MODE=legacy
ID_QUEUE_CODEC=zstd
ID_QUEUE_COMPRESS_ENCRYPTED=true
```

Use the last setting only after reviewing [which encrypted jobs are suitable](docs/Encryption.md). It defaults to `false`. Deploy to every producer, worker, scheduler, web server and CLI process sharing the queues or Horizon history.

Refresh cached configuration and restart long-running processes after each change. Under a process manager use `php artisan horizon:terminate` for Horizon or `php artisan queue:restart` for standard workers. In this phase, producers keep writing Laravel JSON. Workers can read both formats.

### 2. Enable ID writes

```dotenv
ID_QUEUE_MODE=id
```

Keep the codec and encryption settings from step 1. New jobs use ID storage. Workers continue to drain the JSON backlog, including delayed jobs and expired reservations. Horizon automatically writes compact records for ID jobs. Each dispatch writes to one queue. The two ready lists have independent ordering.

### 3. Check the backlog

Run the check for every connection and queue after all old producers stop. Substitute your existing names for `redis` and `orders`.

```sh
php artisan id-queue:check redis --queue=orders --require-empty=legacy
```

The command exits nonzero for pending, reserved or delayed JSON jobs, quarantine entries, overdue receipts or configuration errors. Repeat the check after a retry interval. Once every old queue stays empty, set `ID_QUEUE_MODE=only` to stop polling the legacy lists. You can leave dual reads enabled if older producers still exist.

**Rollback** starts by returning to `legacy`, which writes JSON while continuing to drain ID queues. Keep all decoders and compact readers installed. Follow the [rollback procedure](docs/Migration.md#roll-back) before switching to `off`.

## Configuration

Publish the optional config file with `php artisan vendor:publish --tag=id-queue-config`. Per-connection codec, threshold and exclusion settings take precedence over global defaults.

| Setting | Default | Purpose |
| --- | --- | --- |
| `ID_QUEUE_MODE` | `off` | Choose `legacy`, `id` or `only` for the rollout |
| `ID_QUEUE_CONNECTIONS` | `*` | Restrict the switch to comma-separated Laravel queue connections |
| `ID_QUEUE_CODEC` | `zstd` | Choose `zstd`, `lz4` or `none` |
| `ID_QUEUE_THRESHOLD` | `1024` | Minimum bytes to try compression. The encoded result must save at least 5% |
| `ID_QUEUE_COMPRESS_ENCRYPTED` | `false` | Compress existing encrypted commands inside Laravel encryption |
| `ID_QUEUE_LAZY_EVENTS` | `false` | [Defer raw Horizon event JSON](docs/Worker.md) for commands of 16 KiB or more on PHP 8.4+ |
| `ID_QUEUE_LAZY_MIGRATIONS` | `false` | [Keep large delayed jobs encoded](docs/LazyMigrations.md) during batch updates to existing Horizon history. Requires PHP 8.4+ and the standard migration listener |
| `ID_QUEUE_LAZY_DISPATCH` | `false` | [Defer Laravel dispatch JSON](docs/LazyDispatch.md) for eligible commands of 16 KiB or more on PHP 8.4+. Array casts can omit the unread payload |
| `ID_QUEUE_MIGRATION_WINDOW` | `false` | [Reuse up to 1 MiB of delayed job frames](docs/MigrationWindow.md) across consecutive Horizon reservations. Costs worker memory and checksum CPU |
| `ID_QUEUE_COMPACT_METADATA` | `false` | Omit repeated field names in recognized queue and Horizon payloads. Requires [IQ4 readers](docs/Metadata.md#rollout) |
| `ID_QUEUE_COMPACT_DEFAULTS` | `false` | Omit duplicate IDs and exact defaults in supported Laravel 12 and 13 payloads. Requires [IQ5 readers](docs/Defaults.md#rollout) |
| `ID_QUEUE_PACK_ENCRYPTED` | `false` | Store eligible encrypted commands as binary in IQ3. Requires [compatible readers](docs/Encryption.md#pack-encrypted-commands) everywhere |
| `ID_QUEUE_DASHBOARD` | `auto` | Follow the rollout or explicitly select `read`, `true` or `false` |
| `ID_QUEUE_DASHBOARD_TIMESTAMPS` | `true` | Keep raw `created_at` and `updated_at` fields on compact history. [Check readers before disabling them](docs/History.md) |
| `ID_QUEUE_INLINE_METRICS` | `false` | [Write job and queue metrics with completion](docs/InlineMetrics.md) for eligible Horizon jobs. Changes when runtime is sampled |
| `ID_QUEUE_INLINE_ACK` | `false` | [Combine lease removal and completion](docs/InlineAck.md) on shared standalone Redis. Skips receipt-backed connections |
| `ID_QUEUE_MIRROR_BODIES` | `false` | [Keep a second body hash](docs/Storage.md) for automatic repair |
| `ID_QUEUE_SPARSE_ATTEMPTS` | `false` | [Allocate attempt counters on first reservation](docs/Counters.md) for new jobs |
| `ID_QUEUE_NOTIFY` | `true` | Send Redis wake-ups. [Disable only when every worker polls](docs/Notifications.md) with `block_for=null` |
| `ID_QUEUE_IDLE_PROBE` | `false` | [Reduce traffic on empty queues](docs/IdleProbe.md) with `block_for=null`. Requires primary reads. The first job after idle can take one extra round trip |
| `ID_QUEUE_REUSE_PENDING` | `false` | [Copy the pending payload inside standalone Redis](OPERATIONS.md#reuse-a-pending-horizon-payload) to reduce dispatch traffic. Requires a shared connection and extra Redis CPU |
| `ID_QUEUE_INLINE_PUSH` | `false` | [Write pending history and enqueue or schedule a job in one script](docs/InlinePush.md). Requires a stable, shared standalone database and the standard Horizon listener |
| `ID_QUEUE_DASHBOARD_RECEIPTS` | `false` | [Recover interrupted Horizon updates](OPERATIONS.md#recover-interrupted-horizon-updates). Requires a scheduled repair task |

For individual connections, the [manual drivers](docs/Migration.md#manual-configuration) still work without global activation. The serialized queue envelope must fit in 32 MiB before compression.

## Failure modes

- **Duplicate delivery.** A lease token rejects stale acknowledgements, releases and failure callbacks. A worker can still crash after committing an external effect. Use an idempotency key at the destination. [Optional middleware](docs/Deduplication.md) can suppress overlapping and completed operations.
- **Redis data loss.** Both body copies share a slot. A lost shard or evicted list can still lose jobs. Read the [memory pressure](docs/Pressure.md) and [failover](docs/Failover.md) guides.
- **Unavailable decoders or keys.** Missing keys defer jobs when the driver must decrypt compressed commands. For uncompressed commands, Laravel decrypts at execution and a missing key can consume an attempt. Invalid frames with no usable copy go to quarantine. Keep previous application keys and decoders available for retained history.
- **Interrupted writes.** A lost dispatch reply can leave a job queued. Check application state before retrying. Queue acknowledgement and dashboard updates normally use separate writes. Even a combined script can fail after it removes the lease. Receipts can repair terminal history.

This is a pre-1.0 package. [Concurrent and crash tests](docs/Soak.md) use synthetic data. Rehearse deployment and rollback against your own job classes, Redis topology and failure policy.

[Operations](OPERATIONS.md) · [Test suite](TESTING.md) · [Issues](https://github.com/0x15f/laravel-redis-id-queue/issues) · [MIT license](LICENSE.md)
