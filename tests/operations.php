<?php

// REDIS_PORT=16382 REDIS_CLIENT=phpredis php tests/operations.php /path/to/horizon
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\WorkerOptions;
use Illuminate\Redis\RedisManager;
use Illuminate\Support\Facades\Bus;

use function Orchestra\Testbench\container;

function verify(bool $valid, string $reason): void
{
    if (! $valid) {
        throw new RuntimeException($reason);
    }
}

verify(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass a Horizon checkout with Testbench');
verify(getenv('REDIS_PORT') === '16382', 'Use disposable Redis on loopback port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class TransactionProbe
{
    public int $checks = 0;

    public function __isset(string $key): bool
    {
        return $key === 'afterCommit' && ++$this->checks === 1;
    }

    public function __get(string $key): bool
    {
        return $key === 'afterCommit';
    }
}

final class CommitProbe implements ShouldQueue
{
    use Queueable;

    public static array $handled = [];

    public function __construct(public string $value)
    {
    }

    public function handle(): void
    {
        self::$handled[] = $this->value;
    }
}

$prefix = 'operations_'.bin2hex(random_bytes(8));
foreach (['REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:", 'CACHE_STORE' => 'array'] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
$app->register(IdQueue\ServiceProvider::class);
foreach (['default', 'horizon'] as $name) {
    $target = config("database.redis.$name");
    verify($target['host'] === '127.0.0.1' && (int) $target['port'] === 16382 && empty($target['url']), 'Unsafe Redis target');
}
verify(config('database.redis.client') === 'phpredis' && config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:", 'Expected isolated PhpRedis connections');

// A fleet rollout must be able to identify readers before enabling writes.
config([
    'app.key' => 'base64:'.base64_encode(random_bytes(32)),
    'queue.connections.preflight' => [
        'driver' => 'redis-id', 'connection' => 'default', 'queue' => 'preflight',
        'notify' => false, 'idle_probe' => true, 'compact_metadata' => true, 'lazy_dispatch' => true,
        'codec' => 'zstd', 'pack_encrypted' => true, 'compress_encrypted' => false, 'lazy_events' => true,
    ],
]);
$kernel = app(\Illuminate\Contracts\Console\Kernel::class);
verify($kernel->call('id-queue:check', ['connection' => 'preflight']) === 0, 'Failed reader preflight');
$checked = json_decode($kernel->output(), true, flags: JSON_THROW_ON_ERROR);
verify($checked['notify'] === false && array_key_exists('block_for', $checked) && $checked['block_for'] === null,
    'Incorrect worker notification policy');
verify($checked['idle_probe'] === true, 'Missing idle probe setting');
verify($checked['readable_frame_versions'] === [1, 2, 3, 4, 5], 'Incorrect reader capabilities');
verify($checked['compact_metadata'] === true && $checked['compact_defaults'] === false,
    'Enabling IQ4 must leave IQ5 writes disabled');
verify($checked['lazy_dispatch'] === \IdQueue\DispatchEvents::supported(), 'Incorrect Laravel event capability');
verify($checked['migration_window'] === false, 'Unexpected queue-only migration window');
verify($checked['lazy_migrations'] === false, 'Unexpected queue-only lazy migrations');
verify($checked['pack_encrypted']
    && ! $checked['lazy_events'] && $checked['packable_envelope'] && ! $checked['compress_encrypted'], 'Unexpected packing capabilities');

config(['queue.connections.blocking-probe' => ['driver' => 'redis-id', 'connection' => 'default',
    'queue' => 'preflight', 'block_for' => 1, 'idle_probe' => true, 'compact_defaults' => true]]);
verify($kernel->call('id-queue:check', ['connection' => 'blocking-probe']) === 0, 'Blocking preflight failed');
$blocking = json_decode($kernel->output(), true, flags: JSON_THROW_ON_ERROR);
verify($blocking['idle_probe'] === false, 'Blocking workers must never use idle probes');
verify($blocking['compact_defaults'] === true && $blocking['compact_metadata'] === false,
    'Enabling IQ5 must leave IQ4 writes disabled');
config(['queue.connections.invalid-probe' => ['driver' => 'redis-id', 'idle_probe' => 'false']]);
try {
    app('queue')->connection('invalid-probe');
    throw new RuntimeException('Accepted string idle_probe setting');
} catch (InvalidArgumentException $e) {
    verify(str_contains($e->getMessage(), 'idle_probe'), 'Unexpected idle probe rejection');
}

foreach (['compact_metadata', 'compact_defaults'] as $flag) {
    config(["queue.connections.invalid-$flag" => ['driver' => 'redis-id', $flag => 'false']]);
    try {
        app('queue')->connection("invalid-$flag");
        throw new RuntimeException("Accepted string $flag setting");
    } catch (InvalidArgumentException $e) {
        verify(str_contains($e->getMessage(), $flag), "Unexpected $flag rejection");
    }
}

config(['database.connections.probe' => ['driver' => 'sqlite', 'database' => ':memory:']]);
$db = app('db')->connection('probe');
foreach (['redis-id', 'horizon-id'] as $driver) {
    $route = "routed-$driver";
    config(["queue.connections.$driver" => [
        'driver' => $driver, 'connection' => 'default', 'queue' => 'fallback',
        'codec' => 'zstd', 'after_commit' => true, 'retry_after' => 90,
    ]]);
    $queue = app('queue')->connection($driver);
    $db->beginTransaction();
    $probe = new TransactionProbe;
    $queue->push($probe, '', $route);
    verify($probe->checks === 1 && $queue->size($route) === 0, 'Transaction decision was evaluated twice');
    $db->rollBack();
    verify($queue->size($route) === 0, 'Rolled back probe was enqueued');

    foreach (['rollback', 'commit'] as $action) {
        $db->beginTransaction();
        Bus::dispatch((new CommitProbe(str_repeat($action, 1000)))->onConnection($driver)->onQueue($route));
        verify($queue->size($route) === 0, 'Job visible before commit');
        if ($action === 'rollback') {
            $db->rollBack();
            verify($queue->size($route) === 0, 'Job survived rollback');
        } else {
            $db->commit();
            verify($queue->size($route) === 1 && $queue->size() === 0, 'Wrong route or committed count');
        }
    }
    app('queue.worker')->runNextJob($driver, $route, new WorkerOptions(sleep: 0, maxTries: 1));
    verify(CommitProbe::$handled === [str_repeat('commit', 1000)] && $queue->size($route) === 0, 'Worker dispatch failed');
    CommitProbe::$handled = [];
    if (method_exists($queue, 'resolveQueue')) {
        $routes = $app['queue.routes'];
        foreach (['rollback', 'commit'] as $action) {
            $routes->forward($route, 'before');
            $db->beginTransaction();
            $queue->push(new CommitProbe('deferred'), '', $route);
            $routes->forward($route, 'after');
            $action === 'commit' ? $db->commit() : $db->rollBack();
            verify($queue->size('before') === 0, 'Stale dispatch route used');
            verify($queue->size('after') === (int) ($action === 'commit'), 'Wrong deferred route or job count');
        }
        $job = $queue->pop($route);
        $routes->forward($route, 'next');
        $job->delete();
        verify($job->acknowledged && $queue->size('after') === 0, 'Lease followed new route');
    }
    echo "PASS $driver SQLite rollback, commit, Bus routing and worker\n";
}

// Use dedicated, nonpersistent sockets for incompatible client options.
foreach (['serializer' => [Redis::OPT_SERIALIZER, Redis::SERIALIZER_PHP], 'compression' => [Redis::OPT_COMPRESSION, Redis::COMPRESSION_ZSTD]] as $option => [$key, $setting]) {
    $name = "invalid-$option";
    $redis = new RedisManager($app, 'phpredis', [$name => [
        'host' => '127.0.0.1', 'port' => 16382, 'persistent' => false, $option => $setting,
    ]]);
    $app->instance('redis', $redis);
    $socket = $redis->connection($name);
    verify($socket->client()->getOption($key) === $setting, "Failed to enable $option");
    config(["queue.connections.$name" => ['driver' => 'redis-id', 'connection' => $name, 'queue' => $name]]);
    try {
        app('queue')->connection($name);
        throw new RuntimeException("Accepted incompatible $option");
    } catch (InvalidArgumentException $e) {
        verify(str_contains($e->getMessage(), 'client compression or serialization'), 'Unexpected rejection');
    } finally {
        $socket->disconnect();
    }
    echo "PASS rejected PhpRedis $option\n";
}
