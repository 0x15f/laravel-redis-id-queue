<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use Laravel\Horizon\Contracts\MetricsRepository;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function cpu(): int
{
    $usage = getrusage();

    return 1000000 * ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec'])
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

$client = getenv('REDIS_CLIENT');
verify(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php')
    && getenv('REDIS_PORT') === '16382' && in_array($client, ['phpredis', 'predis'], true),
    'Pass the Horizon fixture and use an isolated Redis on port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
require __DIR__.'/RedisMeter.php';

class EventJob
{
    public static int $runs = 0;
    public static string $expected;

    public function __construct(public string $value) {}

    public function handle(): void
    {
        verify($this->value === self::$expected, 'Incorrect delivery');
        self::$runs++;
    }
}

final class EncryptedEventJob extends EventJob implements ShouldBeEncrypted {}

$prefix = 'listeners_'.bin2hex(random_bytes(8));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_DB' => '0', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $name => $value) {
    $_ENV[$name] = $_SERVER[$name] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $redis = config("database.redis.$name");
    verify($redis['host'] === '127.0.0.1' && (int) $redis['port'] === 16382 && empty($redis['url'])
        && (int) $redis['database'] === 0, 'Unsafe Redis target');
}
verify(config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:"
    && config('database.redis.client') === $client, 'Unexpected Redis settings');
config(['id-queue.dashboard' => true, 'id-queue.inline_metrics' => true, 'id-queue.inline_push' => true]);
$app->register(\IdQueue\ServiceProvider::class);
$meter = new RedisMeter('127.0.0.1', 16382);
$queues = [];
foreach (['off' => 'old', 'on' => 'new'] as $mode => $name) {
    config(["queue.connections.$name" => [
        'driver' => 'horizon-id', 'queue' => $name, 'connection' => 'default', 'codec' => 'zstd',
        'compress_encrypted' => true, 'pack_encrypted' => true, 'compact_metadata' => true,
        'lazy_events' => true, 'lazy_dispatch' => $mode === 'on',
    ]]);
    $queues[$mode] = app('queue')->connection($name);
    verify($queues[$mode]->usesLazyDispatch() === ($mode === 'on'), 'Use the pinned Laravel fixture with PHP 8.4+');
}

$seen = $reads = 0;
$read = false;
$raw = null;
$app['events']->listen([JobQueueing::class, JobQueued::class], static function ($event) use (&$seen, &$read, &$reads, &$raw) {
    verify($event->job instanceof EventJob && in_array($event->connectionName, ['old', 'new'], true), 'Event metadata');
    $seen++;
    if ($read) {
        $reads++;
        if ($event instanceof JobQueueing) {
            $raw = $event->payload;
        } else {
            verify(is_string($raw) && $raw === $event->payload, 'Payload mismatch');
            $raw = null;
        }
    }
});
$totals = [];
foreach ([EventJob::class, EncryptedEventJob::class] as $class) {
    $encrypted = $class === EncryptedEventJob::class;
    $totals[$class] = 0;
    foreach ([65536 => 20, 262144 => 8] as $size => $n) {
        $probe = new $class(EventJob::$expected = str_repeat("product/", intdiv($size, 8)));
        foreach ([false, true] as $read) {
            for ($trial = 0; $trial <= 8; $trial++) {
                foreach ($trial % 2 ? $queues : array_reverse($queues) as $mode => $queue) {
                    $seen = $reads = 0;
                    $before = $meter->snapshot();
                    $base = memory_get_usage();
                    memory_reset_peak_usage();
                    $cpu = cpu();
                    $elapsed = hrtime(true);
                    for ($i = 0; $i < $n; $i++) {
                        $queue->push($probe);
                    }
                    $elapsed = (hrtime(true) - $elapsed) / 1000;
                    $cpu = cpu() - $cpu;
                    $peak = memory_get_peak_usage() - $base;
                    $stats = RedisMeter::delta($before, $meter->snapshot());
                    verify($seen === 2*$n && $reads === ($read ? $seen : 0) && $raw === null, 'Listener count');
                    for ($i = 0; $i < $n; $i++) {
                        $queue->pop()->fire();
                    }
                    $totals[$class] += $n;
                    verify($queue->size() === 0 && EventJob::$runs === array_sum($totals)
                        && app(MetricsRepository::class)->throughputForJob($class) === $totals[$class], 'Completion count');
                    if ($trial > 0) {
                        $traffic = $stats['total_bytes'];
                        $redisCpu = $stats['cpu_us'];
                        echo json_encode(compact('client', 'encrypted', 'size', 'n', 'read', 'trial', 'mode',
                            'elapsed', 'cpu', 'redisCpu', 'peak', 'traffic', 'seen', 'reads'), JSON_THROW_ON_ERROR).PHP_EOL;
                    }
                }
            }
        }
    }
}
