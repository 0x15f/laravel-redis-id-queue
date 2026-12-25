# Redis Cluster promotion

Use a dedicated Redis connection for queues. Monitor replication lag, rejected writes, Redis connection errors, pending receipts and job age by queue. In staging, rehearse promotion with the same TLS, ACLs, persistence policy, client versions and supervisor configuration used by the application. Both clients need access to the node endpoints advertised by Redis. Predis uses `CLUSTER SLOTS` to refresh the map before retrying a dashboard read.

## When the primary changes

A long-lived worker may still route commands to the former primary. In testing, PhpRedis 6.3.0 kept reporting an invalid cluster state after every node agreed on the new owner. A Predis 3.8.2 pipeline could return `MOVED` while reading Horizon.

For a native cluster exception, a Predis connection failure or a recognized Predis routing error, the driver discards the affected connection from Laravel’s Redis manager. If a configured Predis seed refuses connections, the read-only slot lookup can try up to five other seeds. Command retries are disabled again before using the refreshed connection. It repeats a read through the compact dashboard’s `getJobs` or `findFailed` at most once. The driver propagates failures from Lua operations to the caller, including queue counts. A subsequent operation resolves the connection again. Custom code that keeps its own Redis connection must reacquire it.

A producer that loses a reply can have a queued job even if dispatch threw an exception. Reconcile the operation against application state before retrying. Use a stable business key at the database or external API that commits the effect. An acknowledged Redis write may be absent from a lagging replica after an unplanned failure. The body mirror and receipts share the queue slot and can be lost with it.

After a promotion, check that all primaries agree on slot ownership, replicas have caught up and the application can dispatch and process a canary job. Verify its Horizon record and check for overdue receipts. If stale routing errors persist, restart long-lived workers under the process manager and verify every advertised endpoint is reachable.

## Reproduce the promotion test

Use the [test environment](../TESTING.md) with Linux Docker and an isolated runner. Pass the path to the Horizon checkout with Testbench dependencies installed.

```sh
timeout 180 sh scripts/failover.sh /path/to/horizon
```

The script runs six Redis processes inside one temporary container on the host network. It needs free loopback ports 17500–17505 and 27500–27505. It checks process ownership before creating the cluster and checks each server’s run ID before testing. The container is removed when the script exits.

The [test](../tests/failover.php) uses three primaries with one replica each. It deliberately places a test queue and its Horizon records in the same slot, warms both connections and requests a coordinated `CLUSTER FAILOVER`. Both PhpRedis and Predis must pass these checks after topology convergence.

- Completed jobs stay complete, delayed jobs wait until eligible and ready jobs remain available.
- An active worker can finish a reservation. An expired worker cannot acknowledge its replacement.
- A missing body is restored from its mirror. An interrupted dashboard update is repaired once without running the handler.
- A simulated failure thrown after a successful increment reaches the caller. The increment runs once.

## Reproduce an unplanned primary outage

Run the crash test separately. It creates a fresh six-node container for each Redis client.

```sh
IDQ_CRASH_TEST=1 timeout 180 sh scripts/failover.sh /path/to/horizon
```

The test appends a marker in the same slot after the backlog is ready and waits for the replica to acknowledge it. The crash mode requires PHP’s `proc_open` and access to the Docker CLI. The script checks the primary’s Redis run ID and process ID inside the disposable container, sends that process `SIGKILL` and waits for the surviving nodes to agree on the new owner. It then verifies the marker, queue counts, retries, stale acknowledgement rejection and dashboard repairs.

Both modes resume operations after topology convergence. The crash test deliberately limits its claims to a backlog that reached the replica before the outage. Neither test covers an in-flight producer during the election, a network partition, a lost disk, asynchronous replication loss or online resharding. The synthetic write failure tests the package’s recovery wrapper independently of transport-level retries or provider proxies.
