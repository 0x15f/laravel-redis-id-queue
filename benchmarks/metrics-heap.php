<?php

declare(strict_types=1);

use IdQueue\InlineHorizonCompletion;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\MarkJobAsComplete;
use Laravel\Horizon\Stopwatch;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

$client = getenv('REDIS_CLIENT');
verify(isset($argv[2]) && in_array($argv[2], ['on', 'off'], true)
    && in_array($client, ['phpredis', 'predis'], true) && getenv('REDIS_PORT') === '16382'
    && is_file($argv[1].'/vendor/autoload.php'), 'Pass the Horizon checkout and on/off on a disposable test server');
$inline = $argv[2] === 'on';
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class HeapProbe implements ShouldQueue, ShouldBeEncrypted
{
    public static int $runs = 0;

    public function __construct(public string $data) {}

    public function handle(): void
    {
        verify($this->data === str_repeat('catalog:', 512), 'Unexpected command');
        self::$runs++;
    }
}

$prefix = 'metrics_'.bin2hex(random_bytes(10));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $error): never {
    fwrite(STDERR, $error.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $settings = config("database.redis.$name");
    verify($settings['host'] === '127.0.0.1' && (int) $settings['port'] === 16382 && empty($settings['url']),
        'Expected disposable Redis on loopback');
}
verify(config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:"
    && config('database.redis.client') === $client, 'Incorrect client or test prefix');
config([
    'id-queue.dashboard' => true,
    'id-queue.inline_metrics' => $inline,
    'queue.connections.probe' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'probe', 'codec' => 'zstd',
        'compress_encrypted' => true, 'pack_encrypted' => true, 'compact_metadata' => true,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
verify((app(MarkJobAsComplete::class) instanceof InlineHorizonCompletion) === $inline, 'Listener mismatch');
$queue = app('queue')->connection('probe');
$metrics = app(MetricsRepository::class);
$watch = app(Stopwatch::class);
$input = new HeapProbe(str_repeat('catalog:', 512));
$last = null;
$app['events']->listen(JobDeleted::class, static function (JobDeleted $event) use (&$last): void {
    $last = WeakReference::create($event);
});

// Run in one process. Keep each sample independent of growth in the results array.
$jobs = 0;
foreach ([100, 500, 500, 500, 500] as $batch) {
    memory_reset_peak_usage();
    for ($i = 0; $i < $batch; $i++) {
        $id = $queue->push($input);
        $queue->pop()->fire();
        verify($last instanceof WeakReference && $last->get() === null && ! isset($watch->timers[$id]),
            'Completed event or timer retained');
        $last = null;
    }
    $jobs += $batch;
    verify(HeapProbe::$runs === $jobs && $metrics->throughputForQueue('probe') === $jobs
        && $metrics->throughputForJob(HeapProbe::class) === $jobs && $queue->size() === 0,
        'Incorrect completion count');
    $runtime = $metrics->runtimeForQueue('probe');
    verify($runtime >= 0 && $runtime === $metrics->runtimeForJob(HeapProbe::class), 'Inconsistent runtime');
    gc_collect_cycles();
    $heap = memory_get_usage();
    $peak = memory_get_peak_usage();
    printf("%s,%s,%d,%d,%d,%.6f\n", $client, $argv[2], $jobs, $heap, $peak, $runtime);
}
