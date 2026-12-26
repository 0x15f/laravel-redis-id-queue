<?php

// This test flushes the Redis script cache. Use a private, disposable Redis.
// REDIS_PORT=16384 BENCH_DISPOSABLE_REDIS_PORT=16384 php tests/concurrency.php /path/to/horizon

declare(strict_types=1);

use IdQueue\Store;
use Illuminate\Redis\Connections\Connection;

use function Orchestra\Testbench\container;

const WORKERS = 4;
const JOBS = 400;
const BASE = 'queues:{concurrent}';

function ensure(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function waitUntil(Closure $ready): void
{
    $deadline = microtime(true) + 15;
    while (! $ready()) {
        ensure(microtime(true) < $deadline, 'Timed out waiting for concurrent consumers');
        usleep(2000);
    }
}

function connectRedis(): Connection
{
    container()->createApplication();
    $config = config('database.redis.default');
    ensure(config('database.redis.client') === 'phpredis' && empty($config['url'])
        && $config['host'] === '127.0.0.1' && (int) $config['port'] === 16384, 'Unexpected Redis configuration');

    $redis = app('redis')->connection('default');
    $client = $redis->client();
    ensure($client instanceof Redis && $client->getHost() === '127.0.0.1' && $client->getPort() === 16384
        && $client->getOption(Redis::OPT_PREFIX) === $_ENV['REDIS_PREFIX'], 'Unexpected client or prefix');

    return $redis;
}

function body(string $id): string
{
    return "\x00\xff\r\n".hash('sha256', $id, true);
}

function consume(int $worker): void
{
    $redis = connectRedis();
    $store = new Store($redis, BASE, notify: NOTIFY_WORKERS);
    $redis->incr('ready');
    waitUntil(fn () => $redis->exists('start'));

    $sequence = 0;
    while (true) {
        $token = $worker.'-'.++$sequence;
        $store->migrate(5, 8, false);
        $item = $store->reserve($token, 100);
        if ($item === null) {
            if ($store->counts() === [0, 0, 0]) {
                return;
            }
            ensure($sequence < JOBS * 10, 'Queue failed to drain');
            usleep(1000);
            continue;
        }

        [$id, $bytes, $attempts] = $item;
        ensure($bytes === body($id), "Body mismatch for $id");
        $retry = ((int) $id % 4) === 0;
        if ($retry && $attempts === 0) {
            ensure($store->release($id, $token, 5), "Release failed for $id");
            ensure(! $store->ack($id, $token), 'Released lease allowed ack');
            $redis->incr('released');
            continue;
        }
        ensure($attempts === (int) $retry, "Incorrect attempts for $id");
        ensure($store->ack($id, $token), "Ack failed for $id");
        ensure((bool) $redis->hsetnx('completed', $id, (string) $worker), "Duplicate completion for $id");
    }
}

ensure(getenv('REDIS_PORT') === '16384' && getenv('BENCH_DISPOSABLE_REDIS_PORT') === '16384',
    'SCRIPT FLUSH requires explicit consent to use disposable Redis 127.0.0.1:16384');
ensure(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php') && chdir($argv[1]), 'Pass the Horizon checkout');
define('NOTIFY_WORKERS', ! in_array('--polling', $argv, true));
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
foreach (['REDIS_PREFIX' => 'concurrent:'.bin2hex(random_bytes(12)).':', 'REDIS_CLIENT' => 'phpredis',
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PORT' => '16384', 'CACHE_STORE' => 'array'] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}

// Fork before Testbench startup so no Redis sockets are inherited.
$children = [];
for ($worker = 1; $worker <= WORKERS; $worker++) {
    $pid = pcntl_fork();
    ensure($pid !== -1, 'Unable to fork consumer');
    if ($pid === 0) {
        consume($worker);
        exit(0);
    }
    $children[] = $pid;
}

$redis = connectRedis();
$store = new Store($redis, BASE, notify: NOTIFY_WORKERS);
waitUntil(fn () => (int) $redis->get('ready') === WORKERS);
$store->push('probe', 'bytes', 0, null);
ensure($store->reserve('stale', 1) === ['probe', 'bytes', 0], 'Warm reserve failed');
ensure($store->migrate(1, 1) === [['bytes', 1]], 'Lease expiry failed');
ensure((bool) $redis->client()->script('flush'), 'SCRIPT FLUSH failed');
ensure($store->reserve('current', 2) === ['probe', 'bytes', 1], 'Reserve failed after SCRIPT FLUSH');
ensure(! $store->ack('probe', 'stale') && ! $store->release('probe', 'stale', 2)
    && ! $store->quarantine('probe', 'stale'), 'Stale lease modified a live reservation');
ensure($store->ack('probe', 'current'), 'Current lease failed');
echo "SCRIPT FLUSH recovery and stale lease checks passed\n";

for ($i = 1; $i <= JOBS; $i++) {
    $store->push((string) $i, body((string) $i), 0, null);
}
ensure((int) $redis->llen(BASE.':notify') === (NOTIFY_WORKERS ? JOBS : 0), 'Wrong signal count before consumption');
$redis->set('start', '1');
$passed = true;
foreach ($children as $pid) {
    $ok = pcntl_waitpid($pid, $status) === $pid && pcntl_wifexited($status) && pcntl_wexitstatus($status) === 0;
    $passed = $passed && $ok;
}
ensure($passed, 'A consumer failed');

$completed = $redis->hgetall('completed');
ksort($completed, SORT_NUMERIC);
ensure(array_keys($completed) === range(1, JOBS), 'Missing or unexpected completed IDs');
$perWorker = array_count_values($completed);
ksort($perWorker);
ensure(count($perWorker) === WORKERS, 'Expected all consumers to handle jobs');
ensure((int) $redis->get('released') === JOBS / 4, 'Incorrect release count');
ensure($store->counts() === [0, 0, 0], 'Queue did not drain');
foreach (['', ':bodies', ':attempts', ':leases', ':delayed', ':reserved', ':notify', ':quarantine'] as $suffix) {
    ensure(! $redis->exists(BASE.$suffix), "Unexpected Redis key remaining at queue suffix [$suffix]");
}
$redis->del('completed', 'ready', 'start', 'released');
printf("%d unique completions, %d releases, %d consumers (%s), no remaining queue keys\n",
    JOBS, JOBS / 4, WORKERS, implode(', ', $perWorker));

