# Queue and Horizon validation

These checks used disposable Redis instances, synthetic jobs and clean Laravel applications. They establish compatibility for the combinations below. Production traffic, network topology and failover policies can give different results.

## Reusing a migrated job

The [worker report](Reservations.md) describes checks on listener edits, key rotation, competing consumers, cluster promotion and memory pressure. The [replication test](Replication.md) verifies completed IDs and binary history on a replica using the earlier 1cdf5da build. Only the worker comparison includes the latest decode changes.

## Deferred Horizon events and IQ3 memory

The [worker comparison](Worker.md) used the opt-in event setting, independently of IQ3. The full disposable suite ran on PHP 8.3.38 with Laravel 12.78 and PHP 8.4.29 with Laravel 13.48 and 13.49, using Horizon 5.52. Each ran PhpRedis and Predis. The [event tests](../tests/events.php) exercise both PHP runtimes. They cover payload mutation, object and JSON serialization, exact JSON bytes, retries and ordered event delivery to a listener that retains payloads. The [packed cases](../tests/transparent.php) enable both settings.

On the locked 13.48 environment both clients passed the three-primary cluster, history, migration, pressure, planned promotion and forced outage tests. The [concurrent test](Soak.md#large-jobs-with-deferred-events) audited 10,000 jobs. Replication was confirmed before the forced outage. These checks do not establish exactly-once external effects or guarantee recovery of an unreplicated write.

## IQ3 reader and opt-in writer

The [7ac7e03 default benchmark](Frames.md) keeps packing disabled. The [encrypted matrix](PackedBenchmarks.md) isolates the opt-in setting and the [packing-only matrix](PackOnly.md) tests incompressible jobs and uncompressed baselines. Older measurements below predate IQ3. **The earlier mixed-version runs do not establish backward readability of IQ3.** Follow the [reader-first rollout](Encryption.md#deploy-readers-first).

The new test runs covered Laravel 12.78, 13.48 and 13.49 and the separate 13.48 fixture with Horizon changes. Both clients exercised encrypted commands, releases, key changes, history and retries with packing off and on. The [codec tests](../tests/packed.php) cover CBC and GCM, precision differences, size limits, checksums and fallback. Missing LZ4 deferred compressed jobs in both formats without spending an attempt. Both clients passed planned promotion and forced primary failure with a mix of plain and packed jobs after replication. The [40,000-job delivery run](Soak.md#delivery-with-encrypted-packing-enabled) checks recovery before the handler executes. It cannot exclude duplicate external effects or data loss during an unreplicated write.

## Performance changes after v0.3.0

The [comparison with v0.3.0](Dispatch.md) covers both Redis clients, plain and encrypted jobs, compact Horizon and no monitored tags. The [earlier polling benchmark](Polling.md) isolates idle and ready workers. The [current migration test](Due.md) covers delayed jobs and retries. Redis permissions must include EVALSHA and EVAL. Applications should treat internal queue members and lease tokens as opaque strings.

The standalone suites passed on Laravel 12.78, 13.48 and 13.49 with Horizon 5.52.0, plus the 13.48 fixture with the three proposed Horizon changes applied together. This included after-commit and rollback behavior, payload hook normalization, old and new identifiers, migrated event ordering, key rotation, missing decoders and script cache recovery. The three-primary cluster, pressure, planned promotion and forced primary outage tests passed with both clients on the locked 13.48 fixture.

The [mixed-version checks](../checks/cross-version.txt) ran one v0.3.0 and one candidate process on each client with pending payload reuse off and on. In 16 cases, each side dispatched an encrypted job with and without a delay. The other version released it and the original worker ran the second attempt. In eight rollback cases a worker failed a delayed encrypted job, Horizon retried it through Laravel JSON and both versions read the completed history after a further release. All 24 cases passed. This covers both 32-character and 22-character queue members.

Tests covered replacement with equal-length bytes, missing records, wrong Redis types, separate connection names, custom prefixes, bodies over 1 MiB and memory pressure. The cluster suite checks that this setting keeps the ordinary cluster insertion path. The [additional workloads](Coverage.md) cover plain queues, monitored tags and encrypted data that did not compress.

Both clients passed the 52 cluster history checks, including changing monitoring sets. The disposable Redis pressure harness also checked permission restrictions on tag reads. Forwarding tests on Laravel 13 covered after-commit routing, stale routes, failures and recovery via a [maintenance alias](../OPERATIONS.md#recover-interrupted-horizon-updates).

The [concurrent delivery test](Soak.md) ran four times for 10,000 jobs each. Each run included 5,000 encrypted jobs, 2,000 releases, 588 delayed jobs and one worker killed after reservation. We verified every dashboard record and observed no missing or duplicate recorded effects, outstanding receipts, live timers or leftover queue keys. The forced exit occurred before the handler ran. Handlers still need to tolerate redelivery after a side effect.

| Mirrored bodies | PhpRedis | Predis |
| --- | --- | --- |
| Receipts on, reuse off | [Results](../results/delivery-0-phpredis.json) | [Results](../results/delivery-0-predis.json) |
| Receipts off, reuse on | [Results](../results/delivery-1-phpredis.json) | [Results](../results/delivery-1-predis.json) |

Use 10000 as the job count to repeat these runs. The durations include forced exits and ledger writes. Use the paired benchmarks to compare performance.

## Migration and retries for 0.3

| Environment | What passed |
| --- | --- |
| Laravel 13.48 with Horizon 5.52 | Cached configuration, CLI workers, two Horizon workers, both Redis clients and a staged rollback |
| Laravel 13.48 without Horizon | Package discovery, cached configuration, CLI workers, both Redis clients and the same rollout |
| Laravel 12.78, 13.48 and 13.49 with Horizon 5.52 | Standalone integration suite with PhpRedis and Predis, including retries, key rotation, delayed jobs, stale workers, missing decoders, history and transaction rollback |
| Laravel 13.48 with Horizon 5.52 and three proposed Horizon changes applied together | Standalone suite, including timer cleanup, raw retry tags, metrics and dashboard history |

Each clean application ran six unchanged `ShouldBeEncrypted` jobs per client through `off → legacy → id → only → id → legacy`. Every job completed once with the original contents. The drain checks rejected outstanding work and passed once the queues were empty.

The additional Horizon run covered [release timers](https://github.com/laravel/horizon/pull/1866), [last pushed job retention](https://github.com/laravel/horizon/pull/1867) and [combined metrics writes](https://github.com/laravel/horizon/pull/1868). Installing those patches is unnecessary. CI uses stock Horizon.

## Delivery and resource limits

- [Worker crash test](Soak.md) covers 80,000 jobs, half encrypted, 16,000 releases and one forced worker exit per client. No missing or duplicate effects, leftover timers or remaining queue keys were observed. This short run cannot establish long-term memory stability or exactly-once execution.
- [Memory pressure](Pressure.md) covers Redis refusing new writes and interruptions between queue transitions and Horizon updates. Each client drained all 12 accepted jobs after saturation. A failed dispatch can still leave a queued job if a subsequent dashboard write fails.
- [Redis Cluster](Cluster.md) checks cover three primaries, mixed-format migration and dashboard history. [Failover](Failover.md) checks cover planned promotion and a primary outage with replicas. Replication lag can still lose acknowledged writes. Cluster requires Laravel 13.48+ on 13.x.
- [Encrypted workloads](EncryptedBenchmarks.md) compare 9,720 jobs on stock Horizon and both ID variants. Results include one dashboard read per job. The [original measurements](../BENCHMARK.md) cover more payload types and monitored tags.

## Before switching production writers

Use the [migration guide](Migration.md) and [encryption checklist](Encryption.md). Rehearse rollback in staging with the same Redis topology, lease timeouts, decoder extensions and key rotation policy. Compare bytes per job, queue age, worker memory, Redis headroom and dashboard latency for a representative busy period. Check delayed and reserved work as well as ready jobs. Investigate quarantine entries and replay pending dashboard receipts before removing readers.

Delivery remains at least once. Use a durable operation key for payments or other external effects. See [duplicate protection](Deduplication.md) and [storage recovery](Storage.md) for the remaining failure modes.
