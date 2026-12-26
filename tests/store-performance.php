<?php

// REDIS_PORT=16382 REDIS_CLIENT=phpredis php tests/store-performance.php /path/to/horizon

declare(strict_types=1);

use IdQueue\Script;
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
    $prefix = 'poll:'.bin2hex(random_bytes(12)).':';
    $config = ['host' => '127.0.0.1', 'port' => 16382, 'prefix' => $prefix];
    if ($client === 'predis') {
        $config['options'] = ['exceptions' => $exceptions];
    }
    $redis = (new RedisManager($app, $client, ['default' => $config]))->connection();
    $base = 'idq:{'.bin2hex(random_bytes(8)).'}';
    $store = new Store($redis, $base, true);

    try {
        // Migration and reservation are separate when there is work due.
        verify($store->poll('idle', 60, 0, 1, true) === null, 'Empty queue requested migration');
        $store->push('later', 'delayed job', 0, 10);
        verify($store->poll('idle', 60, 9, 1, true) === null, 'Future job triggered migration');
        $store->push('ready', 'now', 0, null);
        verify($store->poll('early', 60, 10, 1, true) === ['migrated' => [['delayed job', 0]]], 'Due job skipped');
        verify($store->counts() === [2, 0, 0], 'Reservation before migration event');
        verify($store->reserve('old', 30) === ['ready', 'now', 0], 'FIFO ordering lost');
        verify($store->poll('next', 60, 30, 1, false) === ['migrated' => []], 'Expired lease skipped');
        verify($store->counts() === [2, 0, 0] && ! $store->ack('ready', 'old'), 'Expired lease survived');
        $redis->hdel($base.':bodies', 'later');
        verify($store->poll('current', 60, 30, 1, true) === ['later', 'delayed job', 0], 'Mirror fallback failed');
        verify($redis->hget($base.':bodies', 'later') === 'delayed job', 'Body not repaired');
        verify($store->ack('later', 'current', "header\n", 60), 'Missing receipt');
        verify($redis->hget($base.':receipts', 'later') === "header\ndelayed job", 'Wrong receipt');
        verify($store->poll('new', 60, 30, 1, true) === ['ready', 'now', 1], 'Attempt count lost');
        verify($store->ack('ready', 'new'), 'Reservation lost');

        $store->push('0', 'zero', 0, null);
        verify($store->poll('numeric', 60, 30, 1, true) === ['0', 'zero', 0], 'Numeric ID mistaken for migration');
        verify($store->ack('0', 'numeric'), 'Numeric ID not acknowledged');

        // During rollout, the worker setting alone cannot tell us whether
        // the producer stored a second copy. Preserve unrelated mirrors.
        $plain = new Store($redis, $base);
        $store->push('legacy-copy', 'keep until ack', 0, null);
        $plain->push('no-copy', 'plain body', 0, null);
        verify($plain->reserve('m', 60)[0] === 'legacy-copy' && $plain->reserve('p', 60)[0] === 'no-copy',
            'Unexpected mixed reservation order');
        verify($plain->ack('no-copy', 'p') && (int) $redis->hlen("$base:mirror") === 1, 'Removed unrelated mirror');
        $redis->hdel("$base:bodies", 'legacy-copy');
        verify($plain->ack('legacy-copy', 'm', "header\n", 60) && ! $redis->exists("$base:mirror")
            && $redis->hget("$base:receipts", 'legacy-copy') === "header\nkeep until ack", 'Lost mirror on rollout');

        // An untouched queue can have no attempts hash at all. Readers with
        // the producer option off must still see and reserve every job.
        $sparse = new Store($redis, $base, false, true);
        $sparse->push('fresh', 'new', 0, 10);
        verify(! $redis->exists("$base:attempts") && $plain->inspect('delayed') === [['new', 0]],
            'Fresh delayed job did not use implicit zero');
        verify($plain->migrate(10, 10) === [['new', 0]] && $plain->inspect('pending') === [['new', 0]]
            && ! $redis->exists("$base:attempts"), 'Migration changed implicit zero');
        verify($plain->reserve('decoder', 30) === ['fresh', 'new', 0] && $sparse->inspect('reserved') === [['new', 1]],
            'First reservation did not initialize attempts');
        verify($sparse->defer('fresh', 'decoder', 20) && $plain->migrate(20, 10) === [['new', 0]],
            'Deferral consumed an attempt');
        verify($sparse->reserve('expired', 30) === ['fresh', 'new', 0] && $plain->migrate(30, 10) === [['new', 1]],
            'Expiry lost the first attempt');
        verify($plain->reserve('owner', 50) === ['fresh', 'new', 1] && ! $sparse->ack('fresh', 'expired')
            && $plain->release('fresh', 'owner', 40), 'Stale lease changed the retry');

        $plain->push('dense', 'old', 0, null);
        $sparse->push('sparse', 'implicit', 0, null);
        $sparse->push('import', 'counted', 3, 41);
        verify($redis->hget("$base:attempts", 'dense') === '0' && ! $redis->hexists("$base:attempts", 'sparse')
            && $redis->hget("$base:attempts", 'import') === '3', 'Wrong stored counts in mixed queue');
        verify($sparse->inspect('pending') === [['old', 0], ['implicit', 0]]
            && $sparse->migrate(41, 10) === [['new', 2], ['counted', 3]], 'Mixed counts changed during rollout');
        foreach (['dense' => 0, 'sparse' => 0, 'fresh' => 2, 'import' => 3] as $id => $prior) {
            [$member, , $attempts] = $plain->reserve('reader', 60);
            verify($member === $id && $attempts === $prior && $sparse->ack($id, 'reader'), 'Wrong mixed reservation');
        }
        verify(! $redis->exists("$base:attempts") && $plain->counts() === [0, 0, 0], 'Mixed queue leaked state');

        // Signals describe available work, not individual IDs. A worker
        // that already took a signal may race either kind of reader.
        $polling = new Store($redis, $base, true, true, false);
        $plain->push('old', 'first', 0, null);
        $polling->push('silent', 'second', 0, null);
        $plain->push('last', 'third', 0, null);
        verify((int) $redis->llen("$base:notify") === 2 && $redis->hget("$base:mirror", 'silent') === 'second'
            && ! $redis->hexists("$base:attempts", 'silent'), 'Mixed push changed notifications, mirror or counters');
        try {
            $polling->block(1);
            throw new RuntimeException('Polling worker entered BLPOP');
        } catch (LogicException) {
            verify((int) $redis->llen("$base:notify") === 2, 'Polling worker consumed a signal before rejecting block');
        }
        verify($plain->block(1) && (int) $redis->llen("$base:notify") === 1, 'Default worker lost its wake-up');
        foreach ([[$polling, 'old', 1], [$plain, 'silent', 1], [$polling, 'last', 0]] as [$reader, $id, $signals]) {
            verify($reader->reserve('reader', 30)[0] === $id && $reader->ack($id, 'reader')
                && (int) $redis->llen("$base:notify") === $signals, 'Mixed readers consumed a wake-up out of order');
        }
        $plain->push('cleanup', 'old', 0, null);
        verify($polling->clear() === 1 && ! $redis->exists("$base:notify"), 'Polling clear left a wake-up');

        // The migrator decides whether a delayed or expired job needs
        // a signal. Both Horizon and plain workers must preserve attempts.
        $plain->push('due', 'later', 0, 10);
        verify($polling->poll('idle', 30, 10, 1, true, true) === ['migrated' => [['later', 0]]]
            && ! $redis->exists("$base:notify"), 'Horizon migration emitted a wake-up');
        verify($polling->reserve('first', 20) === ['due', 'later', 0]
            && $polling->release('due', 'first', 15), 'Polling release lost its job');
        $polling->push('ahead', 'ready', 0, null);
        verify(! $redis->exists("$base:notify")
            && $polling->poll('second', 20, 15, 1, false, true) === ['ahead', 'ready', 0]
            && ! $redis->exists("$base:notify"), 'Plain migration changed FIFO or emitted a wake-up');
        verify($polling->poll('retry', 60, 20, 1, false) === ['migrated' => []]
            && ! $redis->exists("$base:notify") && ! $plain->ack('ahead', 'second'), 'Polling expiry kept a lease or signalled');
        foreach (['due', 'ahead'] as $id) {
            verify($plain->reserve('drain', 60) === [$id, $id === 'due' ? 'later' : 'ready', 1]
                && $plain->ack($id, 'drain'), 'Default reader lost a polling retry');
        }
        $polling->push('rollback', 'scheduled', 0, 40);
        verify($plain->migrate(40, 1) === [['scheduled', 0]] && (int) $redis->llen("$base:notify") === 1
            && $polling->reserve('drain', 60) === ['rollback', 'scheduled', 0]
            && $polling->ack('rollback', 'drain') && ! $redis->exists("$base:notify"), 'Rollback lost a wake-up or job');

        $store->push('first', 'first due', 0, 30);
        $store->push('second', 'second due', 0, 30);
        $redis->set($base.':notify', 'not a list');
        try {
            $store->poll('invalid', 60, 30, 1, true);
            throw new LogicException('Poll ignored wrong destination type');
        } catch (Throwable $error) {
            verify(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
        }
        $redis->del($base.':notify');
        verify($store->counts() === [0, 2, 0], 'Partial migration before type failure');
        foreach (['first', 'second'] as $id) {
            verify($store->poll('batch', 60, 30, 1, true) === ['migrated' => [[$id.' due', 0]]], 'Batch limit ignored');
            verify($store->reserve('batch', 60) === [$id, $id.' due', 0], 'Unexpected order after migration');
            verify($store->ack($id, 'batch'), 'Batch reservation lost');
        }

        // A plain worker can atomically migrate and reserve, including
        // expired leases. Ready items still precede the migrated batch.
        $store->push('one', 'delayed', 0, 30);
        $store->push('two', 'ready', 0, null);
        verify($store->poll('p1', 60, 30, 1, false, true) === ['two', 'ready', 0], 'Lost FIFO order');
        verify($store->poll('p2', 90, 60, 1, false, true) === ['one', 'delayed', 0], 'Skipped delayed item');
        verify(! $store->ack('two', 'p1') && $store->ack('one', 'p2'), 'Wrong expired lease');
        verify($store->poll('p3', 90, 60, 1, false, true) === ['two', 'ready', 1], 'Lost prior attempt');
        verify($store->ack('two', 'p3'), 'Failed plain retry');

        // Redis remains authoritative between the Horizon migration event
        // and reservation. A same-length replacement must never use the hint.
        $hint = str_repeat("A\0", 4096);
        $changed = str_repeat("B\0", 4096);
        $store->push('fresh', $hint, 2, 30);
        $store->push('next', $changed, 1, 31);
        verify($store->poll('m1', 60, 31, 3, true, true) === ['migrated' => [[$hint, 2], [$changed, 1]], 'first' => $hint],
            'Horizon requires migration before reservation');
        verify($store->reserve('other', 60) === ['fresh', $hint, 2], 'Other worker missed migrated job');
        verify($store->reserve('mine', 60, $hint) === ['next', $changed, 1], 'Reused another job after race');
        verify($store->ack('fresh', 'other') && $store->ack('next', 'mine'), 'Wrong owner');
        foreach ([$hint, $changed, '0', str_repeat('x', 1048577)] as $current) {
            $store->push('check', $hint, 0, null);
            $redis->hset("$base:bodies", 'check', $current);
            verify($store->reserve('check', 60, $hint) === ['check', $current, 0], 'Stale or truncated body');
            verify($store->ack('check', 'check'), 'Wrong reservation after hint');
        }
        verify($store->reserve('empty', 60, $hint) === null, 'Hint created a job on an empty queue');

        $store->push('ahead', $changed, 0, null);
        $store->push('behind', $hint, 0, 30);
        verify($store->poll('worker', 60, 30, 1, true, true) === ['migrated' => [[$hint, 0]]], 'Hint behind ready jobs');
        foreach (['ahead', 'behind'] as $id) {
            verify($store->reserve('worker', 60)[0] === $id && $store->ack($id, 'worker'), 'Job reordered');
        }

        $store->push('broken', 'missing', 0, null);
        $redis->hdel($base.':bodies', 'broken');
        $redis->hdel($base.':mirror', 'broken');
        try {
            $store->poll('bad', 60, 30, 1, true);
            throw new LogicException('Malformed job was not quarantined');
        } catch (UnexpectedValueException $error) {
            verify((bool) $redis->hexists($base.':quarantine', 'broken'), 'Quarantine missing');
        }

        // Use a unique script to exercise NOSCRIPT with both Predis error modes.
        // A script error after a write must never replay the write.
        $script = "-- $base\nredis.call('incr', KEYS[1]); return redis.call('llen', KEYS[1])";
        foreach ([1, 2] as $expected) {
            try {
                Script::run($redis, $script, 1, "$base:probe");
                throw new LogicException('Expected a Redis error');
            } catch (Throwable $error) {
                verify(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
            }
            verify((int) $redis->get("$base:probe") === $expected, 'Script skipped or replayed');
        }
        printf("PASS %s polling, lease expiry and script recovery, exceptions=%s\n", $client, $exceptions ? 'on' : 'off');
    } finally {
        $store->clear();
        foreach ([':receipts', ':receipt-due', ':quarantine', ':probe'] as $suffix) {
            $redis->del($base.$suffix);
        }
    }
}

require __DIR__."/batches.php";
checkMigrationChunks($redis);
