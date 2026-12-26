<?php

// REDIS_PORT=16382 REDIS_CLIENT=phpredis php tests/transition-safety.php /path/to/horizon

declare(strict_types=1);

use IdQueue\Codec;
use IdQueue\Store;
use Illuminate\Redis\RedisManager;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $why): void
{
    if (! $ok) {
        throw new RuntimeException($why);
    }
}

verify(getenv('REDIS_PORT') === '16382', 'Use a disposable Redis on loopback port 16382');
verify(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php') && chdir($argv[1]), 'Pass the Horizon checkout');
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
$client = getenv('REDIS_CLIENT');
verify(in_array($client, ['phpredis', 'predis'], true), 'Use PhpRedis or Predis');
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});

foreach ($client === 'predis' ? [true, false] : [true] as $exceptions) {
    $prefix = 'transition:'.bin2hex(random_bytes(12)).':';
    $config = ['host' => '127.0.0.1', 'port' => 16382, 'prefix' => $prefix];
    if ($client === 'predis') {
        $config['options'] = ['exceptions' => $exceptions];
    }
    $redis = (new RedisManager($app, $client, ['default' => $config]))->connection();
    $base = 'idq:{'.bin2hex(random_bytes(8)).'}';
    $store = new Store($redis, $base, true);

    // Preserve the current key, inject a wrong type, and require the script to fail.
    $breakKey = function (string $suffix, Closure $action) use ($base, $redis): void {
        $key = $base.$suffix;
        $exists = $redis->exists($key);
        if ($exists) {
            $redis->rename($key, "$base:backup");
        }
        $redis->set($key, 'wrong type');
        try {
            $action();
            throw new LogicException("Accepted wrong key type for [$suffix]");
        } catch (Throwable $e) {
            verify(str_contains($e->getMessage(), 'WRONGTYPE'), $e->getMessage());
        } finally {
            $redis->del($key);
            if ($exists) {
                $redis->rename("$base:backup", $key);
            }
        }
    };

    try {
        foreach ([':notify', ':attempts', ':mirror', '', ':delayed'] as $suffix) {
            $breakKey($suffix, fn () => $store->push('a', 'job', 0, $suffix === ':delayed' ? 10 : null));
            verify($store->counts() === [0, 0, 0], 'Partial push left a job');
            foreach ([':bodies', ':attempts', ':mirror', ':notify'] as $key) {
                verify(! $redis->exists($base.$key), "Partial push leaked $key");
            }
        }

        // Skipping an initial zero must not bypass the duplicate ID or
        // key type checks, even when the original body is gone.
        $sparse = new Store($redis, $base, false, true);
        $breakKey(':attempts', fn () => $sparse->push('orphan', 'new', 0, null));
        $redis->hset("$base:attempts", 'orphan', 4);
        try {
            $sparse->push('orphan', 'new', 0, null);
            throw new LogicException('Sparse push reused an orphan attempt count');
        } catch (RuntimeException $error) {
            verify(str_contains($error->getMessage(), 'unique queue ID'), $error->getMessage());
        }
        verify($redis->hget("$base:attempts", 'orphan') === '4' && ! $redis->exists("$base:bodies")
            && ! $redis->exists("$base:notify") && $sparse->counts() === [0, 0, 0], 'Partial sparse push');
        $redis->hdel("$base:attempts", 'orphan');

        $plain = new Store($redis, $base);
        // A polling worker still drains tokens from older producers. A bad
        // list type must fail before a push, migration or reservation writes.
        $polling = new Store($redis, $base, notify: false);
        $breakKey(':notify', fn () => $polling->push('bad', 'ready', 0, null));
        verify($polling->counts() === [0, 0, 0] && ! $redis->exists("$base:bodies")
            && ! $redis->exists("$base:attempts"), 'Partial polling push');
        $plain->push('no-mirror', 'ready', 0, null);
        $breakKey(':notify', fn () => $polling->reserve('bad', 100));
        $breakKey(':attempts', fn () => $plain->poll('bad', 100, 0, 10, false));
        verify($plain->counts() === [1, 0, 0] && (int) $redis->llen("$base:notify") === 1
            && $plain->reserve('owner', 100) === ['no-mirror', 'ready', 0]
            && $plain->ack('no-mirror', 'owner'), 'Wrong attempts type consumed an unmirrored job');

        $store->push('a', 'job', 0, null);
        foreach ([':notify', ':leases', ':reserved', ':attempts'] as $suffix) {
            $breakKey($suffix, fn () => $store->reserve('lease', 10));
            verify($store->counts() === [1, 0, 0] && (int) $redis->llen("$base:notify") === 1
                && $store->inspect('pending') === [['job', 0]], 'Reservation changed ready job');
        }

        verify($store->reserve('lease', 10) === ['a', 'job', 0], 'Unable to reserve after repair');
        $reserved = function () use ($store, $redis, $base): void {
            verify($store->counts() === [0, 0, 1] && $store->inspect('reserved') === [['job', 1]]
                && $redis->hget("$base:leases", 'a') === 'lease', 'Lost lease, attempts or body');
        };
        $breakKey(':delayed', fn () => $store->release('a', 'lease', 5));
        $reserved();
        $breakKey(':delayed', fn () => $store->defer('a', 'lease', 5));
        $reserved();
        $breakKey(':attempts', fn () => $store->defer('a', 'lease', 5));
        $reserved();
        foreach ([':receipt-due', ':receipts', ':mirror', ':attempts'] as $suffix) {
            $breakKey($suffix, fn () => $store->ack('a', 'lease', "header\n", 20));
            $reserved();
            verify(! $redis->exists("$base:receipt-due") && ! $redis->exists("$base:receipts"), 'Partial receipt');
        }
        $breakKey(':quarantine', fn () => $store->quarantine('a', 'lease'));
        $reserved();

        $store->push('b', 'other', 0, 10);
        $breakKey(':notify', fn () => $polling->migrate(10, 10, false));
        $breakKey(':notify', fn () => $polling->poll('bad', 60, 10, 10, false, true));
        verify($store->counts() === [0, 1, 1] && $redis->hget("$base:leases", 'a') === 'lease'
            && ! $redis->exists("$base:notify"), 'Partial polling migration');
        foreach (['', ':notify', ':reserved', ':leases', ':attempts'] as $suffix) {
            $breakKey($suffix, fn () => $store->migrate(10, 10));
            verify($store->counts() === [0, 1, 1] && $redis->hget("$base:leases", 'a') === 'lease'
                && ! $redis->exists("$base:notify"), 'Partial migration');
        }

        verify($store->migrate(10, 10) === [['other', 0], ['job', 1]], 'Unable to migrate after repair');
        verify(! $store->ack('a', 'lease'), 'Expired worker acknowledged a migrated job');
        foreach (['b', 'a'] as $id) {
            verify($store->reserve('current', 30)[0] === $id && $store->ack($id, 'current'), 'Unexpected job order');
        }
        verify($store->counts() === [0, 0, 0], 'Queue did not drain');
        // Tiny compressed frames can expand to multiple MiB in the Horizon listener.
        $codec = new Codec('zstd');
        $large = $codec->encode(['data' => str_repeat('x', 2 * 1024 * 1024)]);
        verify(strlen($large) < 1024, 'Expected a small compressed frame');
        foreach (['one', 'two'] as $name) {
            $store->push("reserved-$name", $large, 0, null);
            $store->reserve("lease-$name", 20);
            $store->push("delayed-$name", $large, 0, 20);
        }
        foreach (['one', 'two'] as $name) {
            verify($store->migrate(20, 100) === [[$large, 0], [$large, 1]], 'Unbounded or starved migration');
            foreach (['delayed', 'reserved'] as $source) {
                $id = "$source-$name";
                verify($store->reserve('worker', 25)[0] === $id && $store->ack($id, 'worker'), 'Lost large job');
            }
        }
        verify($store->counts() === [0, 0, 0], 'Large jobs remained queued');
        printf("PASS %s WRONGTYPE integrity and bounded migration, exceptions=%s\n", $client, $exceptions ? 'on' : 'off');
    } finally {
        $store->clear();
        foreach ([':receipts', ':receipt-due', ':quarantine', ':backup'] as $suffix) {
            $redis->del($base.$suffix);
        }
    }
}
