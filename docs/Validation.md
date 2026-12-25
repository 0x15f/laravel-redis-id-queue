# Validation for 0.3

These checks used disposable Redis instances, synthetic jobs and clean Laravel applications. They establish compatibility for the combinations below. Production traffic, network topology and failover policies can give different results.

## Migration and retries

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
