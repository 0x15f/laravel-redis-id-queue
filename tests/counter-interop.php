<?php

declare(strict_types=1);

use IdQueue\ServiceProvider;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Laravel\Horizon\Contracts\JobRepository;

use function Orchestra\Testbench\container;

// Run each phase in a fresh process to load the requested version's actual driver.
function verify(bool $pass, string $message): void
{
    if (! $pass) {
        throw new RuntimeException($message);
    }
}

$metadata = ($argv[5] ?? null) === '--metadata';
$defaults = ($argv[5] ?? null) === '--defaults';
verify(count($argv) === ($metadata || $defaults ? 6 : 5) && getenv('REDIS_PORT') === '16382',
    'Pass Horizon, driver root, random prefix, phase and optional --metadata or --defaults');
[, $horizon, $package, $prefix, $phase] = $argv;
$src = realpath($package.'/src');
verify($src && preg_match('/^[a-f0-9]{32}$/D', $prefix) && chdir($horizon), 'Invalid fixture');
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', $src.'/');
verify(dirname((new ReflectionClass(ServiceProvider::class))->getFileName()) === $src, 'Wrong driver loaded');

final class CounterProbe implements ShouldQueue, ShouldBeEncrypted
{
    public static array $received = [];

    public function __construct(public string $data) {}

    public function handle(): void
    {
        self::$received[] = $this->data;
    }
}

foreach ([
    'APP_KEY' => 'base64:'.base64_encode($prefix), 'QUEUE_CONNECTION' => 'redis',
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "interop:$prefix:q:",
    'HORIZON_PREFIX' => "interop:$prefix:h:", 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $redis = config("database.redis.$name");
    verify($redis['host'] === '127.0.0.1' && (int) $redis['port'] === 16382 && empty($redis['url']), 'Unsafe Redis target');
}
config(['id-queue.dashboard' => true]);
$app->register(ServiceProvider::class);
foreach (['redis-id', 'horizon-id'] as $driver) {
    config(["queue.connections.$driver" => [
        'driver' => $driver, 'queue' => $driver, 'codec' => 'zstd', 'compress_encrypted' => true,
        'sparse_attempts' => $phase === 'sparse', 'connection' => 'default',
        'notify' => $phase === 'dense' || $phase === 'drain',
        'compact_metadata' => $metadata, 'pack_encrypted' => $metadata || $defaults,
        'compact_defaults' => $defaults,
        'lazy_migrations' => true,
    ]]);
    $queue = app('queue')->connection($driver);
    $base = $queue->getQueue(null);
    $redis = $queue->getConnection();
    $body = str_repeat("inventory/$driver/é", 1024);
    $small = str_repeat("inventory/$driver/é", 56);
    if ($phase === 'sparse' || $phase === 'dense') {
        verify($queue->size() === 0, 'Use a fresh prefix');
        $queue->push(new CounterProbe($small));
        $queue->later(0, new CounterProbe($body));
        // Two due jobs while the immediate job is still at the head let
        // a new worker exercise lazy migrations on an older producer's data.
        $queue->later(0, new CounterProbe($body));
        if ($metadata || $defaults) {
            $bodies = $redis->hvals("$base:bodies");
            verify(count($bodies) === 3, 'Missing queue bodies');
            foreach ($bodies as $frame) {
                $mode = ($driver === 'horizon-id' ? 7 : 3) + (str_starts_with(app()->version(), '12.') ? 8 : 0);
                verify(substr($frame, 0, 4) === 'IQ'.chr($defaults ? 5 : 4)."\x01" && ord($frame[12]) === $mode,
                    'Expected a packed positional Zstd body');
            }
        }
        verify((int) $redis->hlen("$base:attempts") === ($phase === 'dense' ? 3 : 0), 'Initial counters');
        verify((int) $redis->llen("$base:notify") === (int) ($phase === 'dense'), 'Initial wake-ups');
    } elseif ($phase === 'release') {
        $job = $queue->pop();
        verify($job->attempts() === 1, 'First attempt');
        verify(strlen($job->getRawBody()) < 4096, 'Expected a small encrypted immediate payload');
        $job->release(0);
    } else {
        verify($phase === 'drain', 'Unknown phase');
        CounterProbe::$received = [];
        foreach ([1, 1, 2] as $expected) {
            $job = $queue->pop();
            verify($job->attempts() === $expected, 'Wrong attempt after migration');
            $job->fire();
            if ($driver === 'horizon-id') {
                $record = app(JobRepository::class)->getJobs([$job->uuid()])->sole();
                verify($record->status === 'completed', 'Missing Horizon completion');
            }
        }
        verify(CounterProbe::$received === [$body, $body, $small] && $queue->size() === 0, 'Delivery mismatch');
        foreach ([':attempts', ':bodies', ':leases', ':quarantine', ':notify'] as $suffix) {
            verify(! $redis->exists($base.$suffix), 'Unexpected queue residue');
        }
    }
}
echo 'PASS '.getenv('REDIS_CLIENT')." $phase with $src\n";
