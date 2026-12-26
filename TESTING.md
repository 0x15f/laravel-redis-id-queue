# Testing 0x15f/laravel-redis-id-queue

Run the commands from the repository root in one Bash session. The [recorded results](BENCHMARK.md) can be rebuilt offline with Python 3.10+ and its standard library. A fresh run also needs PHP, Testbench and isolated Redis instances.

The [IQ5 benchmark](docs/Defaults.md#reproduce) compares frame size, Redis key memory, traffic, throughput and CPU with IQ4 and v0.3.0. The [codec tests](tests/defaults.php) check exact Laravel 12 and 13 layouts, fallbacks and expanded size limits. The standalone suite also exercises encrypted jobs and recovery with IQ5 enabled.

The [combined acknowledgement benchmark](docs/InlineAck.md#reproduce) measures warmed worker requests with inline and separate metrics. The [tag membership tests](docs/PushMembership.md#reproduce) measure matching and unrelated watch lists, including the 16-tag limit, and verify tag indexes before drain and after completion. The earlier [empty-set comparison](docs/PushTags.md#reproduce) includes fresh Horizon connections.

The [command encoding comparison](docs/CommandEncoding.md#reproduce) measures PHP heap and CPU for packing and event JSON, then measures complete jobs with Horizon enabled.

The [idle polling comparison](docs/IdleProbe.md#reproduce) checks the number of commands sent when idle, when leases or delayed jobs exist and when jobs arrive between empty polls. It measures reservation latency separately from throughput.

The [small job comparison](docs/SmallDispatch.md#reproduce) isolates payload preparation and measures enqueue, drain and dashboard reads. It includes a separate experiment with Lua page reads that was excluded from production code.

The [lazy migration comparison](docs/LazyMigrations.md#reproduce) uses only Horizon's stock migration listener. It measures PHP heap, CPU, throughput and traffic with two writer configurations and checks migration by inspecting the dashboard records.

The [delayed push comparison](docs/DelayedPush.md#reproduce) checks enqueue script counts, scheduling and Horizon storage for plain and encrypted jobs. The [migration window comparison](docs/MigrationWindow.md#reproduce) measures repeated transfers during reservation. It includes separate runs for retries, plain Redis queues and all four combinations of frame reuse and deferred Horizon events.

The [Laravel dispatch benchmark](docs/LazyDispatch.md#reproduce) compares eager and deferred event payloads, including listeners that read the entire string. The [combined enqueue benchmark](docs/InlinePush.md#reproduce) separates warmed producers from the first 1, 8 and 64 pushes on a new Horizon client. It checks script counts, independent queue and Horizon storage, job execution and metrics for both clients.

The [event encoding benchmarks](docs/DispatchJson.md#reproduce) measure dispatch with inline metrics disabled and isolate the cost of building Laravel and Horizon event strings. Reproduce [inline Horizon metrics](docs/InlineMetrics.md#reproduce) to check worker script counts, throughput, CPU, memory and traffic, including three larger Predis repeats. See [Horizon completion costs](docs/Completion.md#reproduce) for the earlier comparison of tagged, tagless and monitored jobs. The [attribute benchmark](docs/Attributes.md#reproduce) isolates PHP payload creation and worker heap growth. The [earlier dispatch comparison](docs/DispatchCost.md#reproduce) covers jobs without those attributes.

See also [IQ4 metadata and encrypted packing](docs/Metadata.md#reproduce), [polling and wake-ups](docs/Notifications.md#reproduce), [queue delivery and JSON encoding](docs/Delivery.md#reproduce), [Horizon history](docs/History.md#reproduce) and [sparse attempt counters](docs/Counters.md#reproduce). Earlier comparisons cover [successful jobs and replication](docs/Success.md#reproduce), [migration payload reuse](docs/Reservations.md#reproduce), [full-job replication](docs/Replication.md#reproduce), [queue and Horizon measurements](docs/Redis.md#reproduce), [migration with a replica](docs/MigrationCosts.md#reproduce) and [small job threshold tests](docs/Thresholds.md#reproduce).

If the concurrency test records 400 completions but hangs while waiting for its child processes, try running the test CLI without the gRPC extension. The local PHP 8.4.23 fixture completed the same test with only that extension removed. Keep the application's PHP configuration unchanged.

For the 0.3 rollout, see the [validation report](docs/Validation.md), [encrypted benchmarks](docs/EncryptedBenchmarks.md), [worker crash test](docs/Soak.md) and [memory pressure checks](docs/Pressure.md). Run pressure and failover tests on isolated disposable infrastructure. The commands below reproduce the original dashboard matrix.

For changes after v0.3.0, run the [three-version comparison](docs/Dispatch.md#reproduce), [delayed jobs](docs/Due.md#reproduce), [inspection](docs/Inspection.md#reproduce), the [additional workloads](docs/Coverage.md#reproduce) and [idle, ready and delayed queue measurements](docs/Polling.md#reproduce) on separate disposable Redis instances. The [validation report](docs/Validation.md) includes the mixed-worker checks.

For the IQ3 changes, reproduce the [default comparison](docs/Frames.md#reproduce), [encrypted packing](docs/PackedBenchmarks.md#reproduce) and [packing without compression](docs/PackOnly.md#reproduce). The standalone script includes [packed frames](tests/packed.php), both missing-decoder modes and the rollout checks. Run the [delivery workload](docs/Soak.md#delivery-with-encrypted-packing-enabled) separately.

For deferred Horizon events, see the [worker and migration comparison](docs/Worker.md#reproduce), [packed jobs](docs/WorkerPacked.md#reproduce), [large IQ3 commands](docs/PackedMemory.md) and [concurrent recovery](docs/Soak.md#large-jobs-with-deferred-events).

## Rebuild the supplied results

This function writes the CSVs, an offline explorer and the Markdown report in a scratch directory. The original files stay intact.

```bash
set -eu
repo=$(pwd -P)
work=$(mktemp -d)
echo "$work"

build_queue_report() (
    cd "$1"
    python3 "$repo/benchmarks/summary.py" results/dashboard.jsonl results/dashboard.csv
    python3 "$repo/benchmarks/summary.py" results/dashboard-focus.jsonl results/dashboard-focus.csv
    python3 "$repo/benchmarks/explore.py" results/dashboard.jsonl results/explore.html
    python3 "$repo/benchmarks/report.py"
)

mkdir -p "$work/replay/results"
cp results/dashboard.jsonl results/dashboard-focus.jsonl "$work/replay/results/"
build_queue_report "$work/replay"
```

Each JSONL row is one batch. CSV rows group repeated runs and report medians. The explorer uses the main matrix. The report uses both datasets and checks their dimensions. Review the narrative and cross-zone examples before publishing a new run. They refer to the original measurements.

## Prepare the test app

The recorded environment used Linux, PHP 8.4.29, PhpRedis 6.3.0 with Zstd 1.5.5, ext-lz4 0.8.2 with liblz4 1.9.4, and standalone Redis 8.12.2. Enable pcntl, POSIX, PDO SQLite and the PHP extensions required by Composer. Both Redis clients need the PhpRedis Zstd helpers and raw LZ4 functions for the full suite. Install Git, Composer, GNU patch, redis-server and redis-cli.

The lock file belongs to the Horizon v5.52.0 checkout. It pins Laravel Framework 13.48.0, Testbench 11.5.1 and Predis 3.8.2. The harness registers this package directly against unmodified Horizon and framework sources.

```bash
unset REDIS_URL REDIS_CLUSTER_HOSTS_AND_PORTS REDIS_PASSWORD REDIS_USERNAME ID_QUEUE_DASHBOARD
export REDIS_CLIENT=phpredis REDIS_HOST=127.0.0.1 REDIS_DB=0 QUEUE_CONNECTION=redis CACHE_STORE=array
export REDIS_PORT=16382
stock="$work/stock"
git clone --depth 1 --branch v5.52.0 https://github.com/laravel/horizon.git "$stock"
cp benchmarks/composer.lock "$stock/composer.lock"
COMPOSER_ROOT_VERSION=5.52.0 composer --working-dir="$stock" install --prefer-dist --no-interaction
```

**Use a disposable machine with all four ports free.** The benchmark runs `FLUSHDB SYNC` repeatedly on database 0. The concurrency test issues `SCRIPT FLUSH` on a separate server. Keep all other clients off these instances. The setup verifies the Redis process ID on each port before proceeding.

```bash
for port in 16381 16382 16384 16389
do
    mkdir "$work/$port"
    redis-server --bind 127.0.0.1 --port "$port" --dir "$work/$port" \
        --save "" --appendonly no --maxmemory 1200mb --maxmemory-policy noeviction \
        --daemonize no >"$work/$port/redis.log" 2>&1 &
    pid=$!
    sleep 1
    redis-cli -h 127.0.0.1 -p "$port" INFO server | tr -d '\r' | grep -Fx "process_id:$pid"
    echo "$pid" >"$work/$port/pid"
done
```

## Run the package checks

```bash
BENCH_DISPOSABLE_REDIS_PORT=16384 bash scripts/test.sh "$stock"
php benchmarks/validate.php
```

[The test script](scripts/test.sh) runs integration and dashboard checks with both clients on port 16382 and the concurrency test on 16384. The separate meter validation uses 16389. To rerun only one integration case, use `REDIS_CLIENT=predis php tests/dashboard.php "$stock"` with `REDIS_PORT=16382`.

The `php -n` tests assume Redis and LZ4 are dynamically loaded extensions. See [checks](checks/) for the recorded outcomes.

- 44 codec checks passed, including size and corruption checks. Both drivers deferred a job for 60 seconds when the LZ4 decoder was unavailable, preserving its ID, payload and attempt count.
- Each client passed 686 integration checks and 358 dashboard checks. Coverage includes delayed and expired jobs, release, retry links, stale events, missing dashboard records, monitored and silenced jobs, and mixed JSON and binary reads.
- Both drivers passed SQLite rollback, commit, Bus routing and worker checks. The transport rejected the two tested PhpRedis serializer and compression settings.
- Four concurrent consumers completed 400 unique jobs with 100 releases. Script cache recovery and lease checks passed. No queue keys remained.
- The meter matched known Redis protocol byte counts for idle intervals, PING, pipelined commands and binary SET/GET through 1 MiB.
- The two additional Horizon PHPUnit logs record selected regression runs of 62 tests and 10 tests. The commands above cover the standalone package harness. They do not run Horizon's full test suite.

## Cluster and rolling migration checks

After preparing the same test app, run these checks on an isolated Linux host with Docker, redis-cli and redis-server. The three-primary test needs free loopback ports 17400–17402 and 27400–27402. The [failover harness](docs/Failover.md) creates a separate six-node cluster and checks process ownership before initiating a promotion or stopping a primary.

```bash
timeout 60 sh scripts/cluster.sh
for client in phpredis predis; do
    REDIS_CLIENT="$client" php tests/cluster.php "$stock"
    REDIS_PORT=16382 REDIS_CLIENT="$client" php tests/migration.php "$stock" --cluster
done
timeout 180 sh scripts/failover.sh "$stock"
IDQ_CRASH_TEST=1 timeout 180 sh scripts/failover.sh "$stock"
```

The standalone script also runs both clients through dual reads, rollback, missing and corrupt bodies, lease expiry, failed hooks, cache locks, receipt replay and unsafe Redis key types. Check [migration](docs/Migration.md) for the application rollout sequence and [safeguard overhead](docs/Overhead.md) for the new benchmark.

## Collect fresh measurements

The original matrix used v0.1.0. Run this section in a clean checkout of that tag and reset `repo` to its absolute path. The previous driver patch applies to those sources. Use the [current benchmark](docs/Overhead.md#reproduce) for mirroring and receipts.

```bash
export ID_QUEUE_PRIOR="$work/previous"
mkdir "$ID_QUEUE_PRIOR"
cp -R src "$ID_QUEUE_PRIOR/src"
(cd "$ID_QUEUE_PRIOR" && patch -p2 < "$repo/benchmarks/previous.patch")

export REDIS_PORT=16381 BENCH_DISPOSABLE_REDIS_PORT=16381
for variant in stock prior none zstd lz4
do
    BENCH_TAGS=0 php -d memory_limit=512M benchmarks/horizon.php "$stock" 16381 "$variant" catalog 65536 10 1
done

mkdir -p "$work/fresh/results"
python3 benchmarks/horizon_matrix.py "$stock" "$work/fresh/results/dashboard.jsonl"
python3 benchmarks/horizon_matrix.py "$stock" "$work/fresh/results/dashboard-focus.jsonl" --focus
build_queue_report "$work/fresh"
```

Each smoke command emits one JSON record. The matrix runner requires fresh output paths. The main set has 360 batches and 30,090 measured jobs. The 64 KiB confirmation set has 50 batches and 12,000 measured jobs. The five variants compare stock Horizon, the previous Zstd driver with stock dashboard storage, and the current binary dashboard with no compression, Zstd or LZ4.

The worker checks FIFO order and job data. The dashboard phase reads every completed record once in pages of 25 and verifies its serialized command. Fixtures, compression checks and five warmup jobs are outside measured intervals. Input sizes describe one string property. Redis protocol counters exclude TCP, TLS and replication. Loopback measurements omit production business logic, browser traffic, supervisor polling, cross-zone latency and concurrent saturation. The concurrency check tests correctness only. Failover and persistence recovery remain untested.

After collecting the results, stop only the processes started above.

```bash
for port in 16381 16382 16384 16389
do
    pid=$(cat "$work/$port/pid")
    if redis-cli -h 127.0.0.1 -p "$port" INFO server | tr -d '\r' | grep -Fxq "process_id:$pid"
    then
        kill -TERM "$pid"
    fi
done
```

