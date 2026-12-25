<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function cpu(): int
{
    $time = getrusage();
    return ($time['ru_utime.tv_sec'] + $time['ru_stime.tv_sec']) * 1000000
        + $time['ru_utime.tv_usec'] + $time['ru_stime.tv_usec'];
}

[$script, $horizon, $source, $jobs, $fixture] = $argv;
$jobs = (int) $jobs;
verify($jobs > 0 && $jobs <= 500, 'Unexpected count');
chdir($horizon);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', $source.'/src/');
require $fixture;

class InspectCatalogJob implements ShouldQueue
{
    public function __construct(public string $items, public int $index) {}

    public function handle(): void
    {
        throw new LogicException('An inspection must never execute a queued job');
    }
}

final class SealedCatalogJob extends InspectCatalogJob implements ShouldBeEncrypted {}

$prefix = 'inspect_'.bin2hex(random_bytes(10));
foreach ([
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis',
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PORT' => '16420', 'REDIS_DB' => '0', 'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:", 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $connection) {
    $config = config("database.redis.$connection");
    verify($config['host'] === '127.0.0.1' && (int) $config['port'] === 16420 && empty($config['url']),
        'Unexpected Redis server');
}
verify(config('database.redis.options.prefix') === "$prefix:queue:"
    && config('database.redis.horizon.options.prefix') === "$prefix:horizon:", 'Prefix mismatch');
$probe = new Redis;
$probe->connect('127.0.0.1', 16420);
verify($probe->info('server')['run_id'] === getenv('BENCH_REDIS_ID'), 'Unexpected disposable instance');
config(['id-queue.dashboard' => true, 'queue.connections.inspect' => [
    'driver' => 'horizon-id', 'queue' => 'catalog', 'connection' => 'default',
    'compress_encrypted' => true, 'codec' => 'zstd', 'retry_after' => 90,
]]);
$app->register(\IdQueue\ServiceProvider::class);
$q = app('queue')->connection('inspect');
$r = app('redis')->connection('default');
$client = getenv('REDIS_CLIENT');
verify($client === 'phpredis' ? $r->client() instanceof Redis : $r->client() instanceof \Predis\Client, 'Client mismatch');
verify(realpath((new ReflectionClass($q))->getFileName()) === "$source/src/IdQueue.php", 'Source mismatch');
foreach ([false, true] as $sealed) {
    $class = $sealed ? SealedCatalogJob::class : InspectCatalogJob::class;
    $ids = [];
    $expected = [];
    for ($i = 0; $i < $jobs; ++$i) {
        $job = new $class(Fixtures::make('mixed', 65536, $i), $i);
        $expected[] = hash('sha256', serialize($job));
        $ids[] = $q->push($job);
    }
    unset($job);
    $baseKey = $q->getQueue(null);
    $before = $r->lrange($baseKey, 0, -1);
    verify(count($before) === $jobs && $q->size() === $jobs, 'Missing queued jobs');
    foreach ($before as $member) {
        $raw = $r->hget("$baseKey:bodies", $member);
        verify(str_starts_with($raw, $sealed ? "IQ\x02" : "IQ\x01")
            && \IdQueue\Codec::compression($raw) === 'zstd', 'Unexpected queue frame');
    }
    unset($raw);
    verify(count($q->pendingJobs()) === $jobs, 'Warmup failed');
    gc_collect_cycles();
    $base = memory_get_usage();
    memory_reset_peak_usage();
    $start = cpu();
    $clock = hrtime(true);
    $rows = $q->pendingJobs();
    $elapsed = (hrtime(true) - $clock) / 1000;
    $spent = cpu() - $start;
    $peak = memory_get_peak_usage() - $base;
    $held = memory_get_usage() - $base;
    verify(count($rows) === $jobs, 'Incorrect inspection count');
    foreach ($rows as $i => $row) {
        verify($row->uuid === $ids[$i] && $row->queue === 'catalog' && $row->attempts === 0
            && $row->name === $class && $row->createdAt !== null && $row->payload['uuid'] === $ids[$i]
            && $row->payload['attempts'] === 0, 'Incorrect inspection metadata or order');
        $cmd = $row->payload['data']['command'];
        verify(str_starts_with($cmd, 'O:') !== $sealed, 'Expected encryption state');
        verify(hash('sha256', $sealed ? app('encrypter')->decrypt($cmd) : $cmd) === $expected[$i],
            'Command contents changed');
    }
    unset($rows, $row, $cmd);
    verify($r->lrange($baseKey, 0, -1) === $before && $q->reservedSize() === 0
        && $q->delayedSize() === 0 && $q->clear() === $jobs, 'Inspection changed queue membership');
    echo json_encode(compact('jobs', 'client', 'sealed', 'peak', 'held', 'elapsed', 'spent'),
        JSON_THROW_ON_ERROR).PHP_EOL;
}
