<?php

use IdQueue\Codec;
use Illuminate\Queue\WorkerOptions;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\RedisQueue as HorizonQueue;

use function Orchestra\Testbench\container;

require __DIR__.'/RedisMeter.php';
require __DIR__.'/Fixtures.php';

final class CompressionBenchJob
{
    public const TAG = 'bench:catalog';
    public static bool $monitored = false;
    public static int $done = 0;
    public static array $hashes = [];

    public function __construct(public string $data, public int $idx) {}

    public function tags(): array
    {
        return self::$monitored ? [self::TAG] : [];
    }

    public function handle(): void
    {
        if ($this->idx !== self::$done || hash('xxh3', $this->data) !== self::$hashes[$this->idx]) {
            throw new RuntimeException('Job failed order or hash validation');
        }
        self::$done++;
    }
}

function measure(RedisMeter $meter, Closure $work): array
{
    $before = $meter->snapshot();
    memory_reset_peak_usage();
    $base = memory_get_usage();
    $usage = getrusage();
    $start = hrtime(true);
    $work();
    $elapsed = (hrtime(true) - $start) / 1000;
    $end = getrusage();
    $peak = memory_get_peak_usage();
    $after = $meter->snapshot();

    $cpu = fn ($key) => ($end["ru_$key.tv_sec"] - $usage["ru_$key.tv_sec"]) * 1000000
        + $end["ru_$key.tv_usec"] - $usage["ru_$key.tv_usec"];
    $user = $cpu('utime');
    $sys = $cpu('stime');

    return [
        'elapsed_us' => round($elapsed, 3),
        'php_user_us' => $user, 'php_sys_us' => $sys, 'php_cpu_us' => $user + $sys,
        'php_peak_bytes' => $peak, 'php_extra_bytes' => $peak - $base,
        'redis' => RedisMeter::delta($before, $after),
    ];
}

if ($argc !== 8) {
    throw new InvalidArgumentException('Usage: php horizon.php ROOT PORT VARIANT KIND SIZE N REPEAT');
}
[, $root, $port, $codec, $kind, $size, $n, $repeat] = $argv;
$mode = 'horizon';
$monitored = CompressionBenchJob::$monitored = getenv('BENCH_TAGS') === '1';
$stock = $codec === 'stock';
$prior = $codec === 'prior';
$algorithm = $prior ? 'zstd' : ($stock ? 'none' : $codec);
if (! ctype_digit($port) || (int) $port < 10000 || (int) $port > 65535 ||
    getenv('BENCH_DISPOSABLE_REDIS_PORT') !== $port || getenv('REDIS_PORT') !== $port) {
    throw new RuntimeException('Use a dedicated local disposable Redis and set BENCH_DISPOSABLE_REDIS_PORT and REDIS_PORT to its high port');
}
if (! in_array($codec, ['stock', 'prior', 'none', 'zstd', 'lz4'], true)
    || ! ctype_digit($n) || (int) $n < 1 || ! ctype_digit($size) || ! ctype_digit($repeat)) {
    throw new InvalidArgumentException('Invalid benchmark arguments');
}
$size = (int) $size;
$n = (int) $n;
$repeat = (int) $repeat;
$port = (int) $port;
if (! chdir($root)) {
    throw new RuntimeException('Invalid Testbench root');
}
$loader = require getcwd().'/vendor/autoload.php';
if (! $stock) {
    $base = $prior ? getenv('ID_QUEUE_PRIOR') : __DIR__.'/..';
    if (! $base || ! is_file($base.'/src/ServiceProvider.php')) {
        throw new RuntimeException('Missing queue package. For prior set ID_QUEUE_PRIOR to its absolute path.');
    }
    $loader->addPsr4('IdQueue\\', $base.'/src/');
}
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PORT' => (string) $port, 'REDIS_DB' => '0',
    'REDIS_CLIENT' => 'phpredis', 'REDIS_PREFIX' => 'bench:queue:', 'HORIZON_PREFIX' => 'bench:horizon:',
    'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
if (! $stock) {
    if (! $prior) {
        config(['id-queue.dashboard' => true]);
    }
    $app->register(\IdQueue\ServiceProvider::class);
}
config(['queue.connections.bench' => [
    'driver' => $stock ? 'redis' : 'horizon-id',
    'connection' => 'default', 'queue' => 'default', 'retry_after' => 90,
    'codec' => $algorithm, 'threshold' => 1024,
]]);
if (config('database.redis.client') !== 'phpredis') {
    throw new RuntimeException('Expected phpredis');
}
foreach (['default', 'horizon'] as $connection) {
    $config = config("database.redis.$connection");
    if (! empty($config['url']) || $config['host'] !== '127.0.0.1' || (int) $config['port'] !== $port
        || (int) $config['database'] !== 0) {
        throw new RuntimeException("Unexpected endpoint for $connection");
    }
}
$redis = app('redis')->connection('default');
$client = $redis->client();
if ($client->getHost() !== '127.0.0.1' || $client->getPort() !== $port || $client->getDBNum() !== 0) {
    throw new RuntimeException('Unexpected Redis client endpoint');
}
$repo = app(JobRepository::class);
$repository = $repo::class;
$expectedRepository = ($stock || $prior)
    ? \Laravel\Horizon\Repositories\RedisJobRepository::class
    : \IdQueue\DashboardRepository::class;
if ($repository !== $expectedRepository) {
    throw new RuntimeException("Expected $expectedRepository, got $repository");
}
$tags = app(TagRepository::class);
$flush = function () use ($client, $tags, $monitored) {
    if (! $client->rawCommand('FLUSHDB', 'SYNC')) {
        throw new RuntimeException('Unable to clear disposable benchmark database');
    }
    if ($monitored) {
        $tags->monitor(CompressionBenchJob::TAG);
    }
};
$queue = app('queue')->connection('bench');
if ($queue::class !== ($stock ? HorizonQueue::class : \IdQueue\IdQueue::class)) {
    throw new RuntimeException('Unexpected queue driver');
}
$worker = app('queue.worker');
$options = new WorkerOptions(sleep: 0, maxTries: 1);
$jobs = $ids = $expected = [];
for ($i = 0; $i < max(5, $n); $i++) {
    $data = Fixtures::make($kind, $size, $i);
    $jobs[] = new CompressionBenchJob($data, $i);
    $expected[] = hash('xxh3', serialize($jobs[$i]));
    CompressionBenchJob::$hashes[] = hash('xxh3', $data);
}
$push = function (int $count) use ($jobs, $queue, &$ids) {
    for ($i = 0; $i < $count; $i++) {
        $ids[] = $queue->push($jobs[$i]);
    }
};
$drainJobs = function (int $count) use ($worker, $options) {
    for ($i = 0; $i < $count; $i++) {
        $worker->runNextJob('bench', 'default', $options);
    }
};
$key = $queue->getQueue(null);
$verify = function (int $count) use ($queue, $tags, $monitored, $redis, $key, &$ids) {
    if (CompressionBenchJob::$done !== $count || $queue->size() !== 0) {
        throw new RuntimeException('Failed job count or queue size check');
    }
    foreach ([':bodies', ':attempts', ':leases'] as $suffix) {
        if ($redis->exists($key.$suffix)) {
            throw new RuntimeException("Queue metadata remains after drain: $suffix");
        }
    }
    $horizon = app('redis')->connection('horizon');
    if ($horizon->zcard('completed_jobs') !== $count || $horizon->zcard('failed_jobs') || $horizon->zcard('pending_jobs')
        || count(array_unique($ids)) !== $count || $tags->count(CompressionBenchJob::TAG) !== ($monitored ? $count : 0)) {
        throw new RuntimeException('Unexpected Horizon completion or tag state');
    }
};

// This phase includes JSON parsing and verification of each serialized job and its index.
$readDashboard = function () use ($repo, &$ids, $expected) {
    $index = 0;
    foreach (array_chunk($ids, 25) as $page) {
        $records = $repo->getJobs($page);
        if (count($records) !== count($page)) {
            throw new RuntimeException('Missing Horizon jobs');
        }
        foreach ($records as $record) {
            $payload = json_decode($record->payload, true, flags: JSON_THROW_ON_ERROR);
            $command = $payload['data']['command'] ?? null;
            if ($record->status !== 'completed' || $record->id !== $ids[$index]
                || ! is_string($command) || hash('xxh3', $command) !== $expected[$index]) {
                throw new RuntimeException("Invalid Horizon completion, order or payload at $index");
            }
            $index++;
        }
        unset($records, $record, $payload, $command);
    }
};

// Verify all compression decisions in a separate replay, outside all timed phases.
$flush();
$push($n);
if ($redis->llen($key) !== $n || (! $stock && $redis->hlen($key.':bodies') !== $n)) {
    throw new RuntimeException('Unexpected number of queued IDs or bodies');
}
$compressed = 0;
$compressed_sample = false;
for ($i = 0; $i < $n; $i++) {
    $id = $redis->lindex($key, $i);
    if ($stock) {
        $payload = json_decode($id, true, flags: JSON_THROW_ON_ERROR);
        if (! isset($payload['data']['command']) || isset($payload['data']['commandCompression'])) {
            throw new RuntimeException('Expected an uncompressed Laravel payload');
        }
        continue;
    }
    if (! is_string($id) || ! preg_match('/\A(?:[0-9a-f]{32}|[A-Za-z0-9_-]{21}[AQgw])\z/', $id)) {
        throw new RuntimeException('Expected a 128-bit hex or unpadded base64url ID on the ready list');
    }
    $bytes = $redis->hget($key.':bodies', $id);
    if (! is_string($bytes) || $bytes === '') {
        throw new RuntimeException('Missing job body');
    }
    $actual = Codec::compression($bytes);
    $marked = $actual !== 'none';
    if ($marked && $actual !== $algorithm) {
        throw new RuntimeException('Unexpected codec marker');
    }
    $compressed += (int) $marked;
    if ($i === 0) {
        $compressed_sample = $marked;
    }
}
unset($id, $bytes, $actual, $payload);
$ids = [];
$flush();
$push(5);
$drainJobs(5);
$verify(5);
$readDashboard();
$ids = [];
CompressionBenchJob::$done = 0;
$flush();
gc_collect_cycles();

$meter = new RedisMeter('127.0.0.1', $port);
$enqueue = measure($meter, fn () => $push($n));
$drain = measure($meter, fn () => $drainJobs($n));
$verify($n);
$dashboard = measure($meter, $readDashboard);
$redis_retained_delta = $drain['redis']['memory_after_bytes'] - $enqueue['redis']['memory_before_bytes'];

echo json_encode(compact('mode', 'codec', 'kind', 'size', 'n', 'repeat', 'monitored', 'compressed',
    'compressed_sample', 'enqueue', 'drain', 'dashboard', 'redis_retained_delta', 'repository'), JSON_THROW_ON_ERROR).PHP_EOL;

