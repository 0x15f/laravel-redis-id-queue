#!/usr/bin/env bash
set -euo pipefail

horizon=${1:-${HORIZON_PATH:-}}
if [[ -z "$horizon" || ! -f "$horizon/vendor/autoload.php" ]]; then
    echo 'Pass a Horizon checkout with Testbench dependencies installed.' >&2
    exit 1
fi
if [[ ${BENCH_DISPOSABLE_REDIS_PORT:-} != 16384 ]]; then
    echo 'Use disposable Redis instances on loopback ports 16382 and 16384.' >&2
    echo 'Set BENCH_DISPOSABLE_REDIS_PORT=16384 to allow SCRIPT FLUSH on 16384.' >&2
    exit 1
fi

horizon=$(cd "$horizon" && pwd)
cd "$(dirname "$0")/.."
export REDIS_HOST=127.0.0.1 REDIS_PORT=16382 REDIS_CLIENT=phpredis
export CACHE_STORE=array QUEUE_CONNECTION=redis
unset REDIS_URL

php -r '
if (!defined("Redis::COMPRESSION_ZSTD") || !method_exists(Redis::class, "_compress")
    || !function_exists("lz4_compress_raw") || !function_exists("lz4_uncompress_raw")
    || !extension_loaded("pdo_sqlite") || !function_exists("pcntl_fork")) {
    throw new RuntimeException("Install PhpRedis with Zstd, LZ4, pdo_sqlite and pcntl.");
}
'
php tests/codec.php
php tests/codec-performance.php "$horizon"
php tests/packed.php "$horizon"
php tests/metadata.php "$horizon"
php tests/defaults.php "$horizon"
php tests/attributes.php "$horizon"
php tests/required-codecs.php
php -n tests/required-codecs.php missing
php -n tests/required-codecs.php broken
php -d disable_functions=lz4_uncompress_raw tests/required-codecs.php decoder
php tests/missing-codec.php
php -n tests/missing-codec.php
php -n tests/missing-codec.php configure
php -d disable_functions=lz4_compress_raw,lz4_uncompress_raw tests/missing-codec.php
for client in phpredis predis; do
    REDIS_CLIENT="$client" php tests/integration.php "$horizon"
    REDIS_CLIENT="$client" php tests/dashboard.php "$horizon"
    REDIS_CLIENT="$client" php tests/timers.php "$horizon" --inline
    REDIS_CLIENT="$client" php tests/inline-push.php "$horizon"
    REDIS_CLIENT="$client" php tests/inline-ack.php "$horizon"
    REDIS_CLIENT="$client" php tests/inline-ack.php "$horizon" --inline
    REDIS_CLIENT="$client" php tests/lazy-dispatch.php "$horizon"
    REDIS_CLIENT="$client" php tests/lazy-migrations.php "$horizon"
    REDIS_CLIENT="$client" php tests/migration-window.php "$horizon"
    REDIS_CLIENT="$client" php tests/idle-probe.php "$horizon"
    for test in events rollout migration encrypted transparent history pending-frame timers deduplication recovery receipts store-performance transition-safety stale-failure; do
        REDIS_CLIENT="$client" php "tests/$test.php" "$horizon"
    done
    REDIS_CLIENT="$client" php tests/transparent.php "$horizon" --packed
    REDIS_CLIENT="$client" php tests/transparent.php "$horizon" --defaults
    REDIS_CLIENT="$client" php tests/transparent.php "$horizon" --defaults --packed
    REDIS_CLIENT="$client" php tests/stale-failure.php "$horizon" compact
done
php tests/operations.php "$horizon"
php -d disable_functions=lz4_uncompress_raw tests/defer.php "$horizon"
php -d disable_functions=lz4_uncompress_raw tests/defer.php "$horizon" --packed
php -d disable_functions=lz4_uncompress_raw tests/defer.php "$horizon" --defaults
php -d disable_functions=lz4_uncompress_raw tests/defer.php "$horizon" --defaults --packed
REDIS_PORT=16384 php tests/concurrency.php "$horizon"
REDIS_PORT=16384 php tests/concurrency.php "$horizon" --polling
