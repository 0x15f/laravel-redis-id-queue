<?php

declare(strict_types=1);

use IdQueue\Codec;
use IdQueue\DashboardPayload;
use IdQueue\MigrationPayload;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Events\JobsMigrated;
use Laravel\Horizon\Listeners\MarkJobsAsMigrated;
use Laravel\Horizon\Stopwatch;

use function Orchestra\Testbench\container;

function check(bool $ok, string $reason): void
{
    if (! $ok) {
        throw new RuntimeException($reason);
    }
}

$client = getenv('REDIS_CLIENT');
check(getenv('REDIS_PORT') === '16382' && in_array($client, ['phpredis', 'predis'], true)
    && isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Use disposable Redis and pass the Horizon fixture');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class MigrationProbe
{
    public static array $handled = [];

    public function __construct(public string $text) {}

    public function handle(): void
    {
        self::$handled[] = $this->text;
    }
}

final class SecretMigrationProbe extends MigrationProbe implements ShouldBeEncrypted {}

function verifyCommand(array $data, MigrationProbe $probe, int $attempts, string $pushed): void
{
    $command = $data['data']['command'];
    if ($probe instanceof ShouldBeEncrypted) {
        $command = app('encrypter')->decrypt($command);
    }
    check($command === serialize($probe) && $data['attempts'] === $attempts && $data['pushedAt'] === $pushed,
        'Migration changed the command, attempt count or dispatch timestamp');
}

$prefix = 'lazy_migration_'.bin2hex(random_bytes(8));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $target = config("database.redis.$name");
    check($target['host'] === '127.0.0.1' && (int) $target['port'] === 16382 && empty($target['url']), 'Unsafe Redis target');
}
check(config('database.redis.client') === $client && config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:", 'Unexpected Redis config');
$base = [
    'driver' => 'horizon-id', 'queue' => 'orders', 'connection' => 'default', 'migration_batch_size' => 100,
    'codec' => 'zstd', 'compress_encrypted' => true, 'pack_encrypted' => true, 'lazy_migrations' => true,
];
config([
    'id-queue.dashboard' => true,
    'queue.connections.basic' => $base,
    'queue.connections.compact' => [
        'compact_metadata' => true, 'lazy_events' => true, 'migration_window' => true, 'sparse_attempts' => true,
    ] + $base,
]);
$app->register(\IdQueue\ServiceProvider::class);
$dashboard = app('redis')->connection('horizon');
$jobs = app(JobRepository::class);
if (PHP_VERSION_ID >= 80400) {
    $app['events']->defer(function () use ($app) {
        check(! MigrationPayload::eligible($app), 'Deferred event could outlive the snapshot');
    }, [JobsMigrated::class]);
    $app->extend(MarkJobsAsMigrated::class, static fn ($listener) => $listener);
    check(! MigrationPayload::eligible($app), 'Wrapped migration listener still eligible');
    $app->forgetExtenders(MarkJobsAsMigrated::class);
}
$now = Carbon::now()->startOfSecond();
$text = str_repeat("café/東京\n\0\"".base64_encode(random_bytes(2048)), 24);
try {
    // Exercise the stock listener alone first, then add an observer to
    // the same live queue after the producer and worker have warmed up.
    foreach (['basic', 'compact', 'observed'] as $case) {
        Carbon::setTestNow($now);
        MigrationProbe::$handled = $events = $expected = [];
        $queue = app('queue')->connection($case === 'basic' ? 'basic' : 'compact');
        if (PHP_VERSION_ID >= 80400) {
            check(MigrationPayload::eligible($app), 'Stock migration listener was not eligible');
        }
        if ($case === 'observed') {
            $app['events']->listen(JobsMigrated::class, static function (JobsMigrated $event) use (&$events, &$expected) {
                $ids = [];
                foreach ($event->payloads as $payload) {
                    $id = $payload->id();
                    [$probe, $attempts, $pushed] = $expected[$id];
                    check($payload instanceof DashboardPayload && $payload->value === json_encode(
                        $payload->decoded, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE
                    ), 'Observer received incomplete event JSON');
                    verifyCommand($payload->decoded, $probe, $attempts, $pushed);
                    $payload->decoded['data']['command'] = 'observer edit';
                    $ids[] = $id;
                }
                $events[] = $ids;
            });
            if (PHP_VERSION_ID >= 80400) {
                check(! MigrationPayload::eligible($app), 'Missed a newly registered migration listener');
            }
        }

        // Distinct scores make migration order deterministic. The fifth
        // job was already reserved once and has a nonzero attempt count.
        foreach ([false, true, false, true, true, false] as $index => $encrypted) {
            $probe = $encrypted ? new SecretMigrationProbe($index.$text) : new MigrationProbe($index.$text);
            $released = $index === 4;
            if ($released) {
                $id = $queue->push($probe);
                $first = $queue->pop();
                check($first->getJobId() === $id && $first->attempts() === 1, 'Expected initial reservation');
                $first->release(5);
            } else {
                $id = $queue->later($index + 1, $probe);
            }
            $expected[$id] = [$probe, (int) $released, $dashboard->hget($id, 'iq_pushed')];
            if (PHP_VERSION_ID >= 80400 && $case === 'basic' && $index < 2) {
                $type = new ReflectionClass(DashboardPayload::class);
                $frame = $dashboard->hget($id, 'payload');
                $lazy = MigrationPayload::capture(new Codec, $frame, 0, 'basic', 'orders', $eager);
                check($lazy && $type->isUninitializedLazyObject($lazy) && $eager === null
                    && MigrationPayload::fields($lazy) === [$id, 0, $expected[$id][2]]
                    && $type->isUninitializedLazyObject($lazy), 'Reading migration fields expanded a command');
                $jobs->migrated('basic', 'orders', collect([$lazy]));
                check($type->isUninitializedLazyObject($lazy), 'Complete history initialized the payload');
                $weak = WeakReference::create($lazy);
                unset($lazy);
                check($weak->get() === null, 'Migration index retained an unused payload');
                $lazy = MigrationPayload::capture(new Codec, $frame, 2, 'basic', 'orders', $eager);
                check($lazy->id() === $id && $lazy->connectionName === 'basic' && $lazy->queueName === 'orders'
                    && $lazy->value === json_encode($lazy->decoded, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE)
                    && MigrationPayload::fields($lazy) === null, 'Reading the deferred snapshot failed');
                verifyCommand($lazy->decoded, $probe, 2, $expected[$id][2]);
                unset($lazy);
            }
            if ($index === 2 || $index === 3) {
                // Remove both the hash and indexes. Migration itself must
                // recover them before either job can be reserved.
                $dashboard->del($id);
                $dashboard->zrem('recent_jobs', $id);
                $dashboard->zrem('pending_jobs', $id);
            }
        }
        $ids = array_keys($expected);
        check(count($ids) === 6 && ! $queue->pop() && $queue->delayedSize() === 6, 'Premature migration');
        Carbon::setTestNow($now->copy()->addSeconds(5));
        $job = $queue->pop();
        check($job && $job->getJobId() === $ids[0] && $queue->delayedSize() === 1, 'Wrong batch boundary');
        foreach (array_slice($ids, 1, 4) as $id) {
            [$probe, $attempts, $pushed] = $expected[$id];
            $frame = $dashboard->hget($id, 'payload');
            check(Codec::compression($frame) === 'zstd' && $dashboard->ttl($id) > 0
                && is_numeric($dashboard->zscore('recent_jobs', $id)) && is_numeric($dashboard->zscore('pending_jobs', $id))
                && $dashboard->hget($id, 'delay') === '0' && $dashboard->hget($id, 'iq_pushed') === $pushed,
                'Missing compact pending history after migration');
            if ($probe instanceof ShouldBeEncrypted) {
                check(ord($frame[2]) === 3 || (ord($frame[2]) === 4 && (ord($frame[12]) & 3) === 3),
                    'Expected a packed encrypted frame');
            }
            $row = $jobs->getJobs([$id])->sole();
            check($row->status === 'pending' && $row->id === $id && $row->queue === 'orders', 'Wrong pending job');
            verifyCommand(json_decode($row->payload, true, flags: JSON_THROW_ON_ERROR), $probe, $attempts, $pushed);
        }
        foreach ($ids as $index => $id) {
            if ($index === 5) {
                check($queue->pop() === null, 'Future job reserved early');
                Carbon::setTestNow($now->copy()->addSeconds(6));
            }
            $job = $index ? $queue->pop() : $job;
            [$probe, $attempts, $pushed] = $expected[$id];
            check($job && $job->getJobId() === $id && $job->attempts() === $attempts + 1, 'Incorrect reservation');
            $job->fire();
            check($job->acknowledged && MigrationProbe::$handled[$index] === $probe->text, 'Wrong job delivered');
            $row = $jobs->getJobs([$id])->sole();
            check($row->status === 'completed', 'Missing completion');
            verifyCommand(json_decode($row->payload, true, flags: JSON_THROW_ON_ERROR), $probe, $attempts + 1, $pushed);
        }
        check(count(MigrationProbe::$handled) === 6 && ! $queue->size() && ! $dashboard->zcard('pending_jobs')
            && ! app(Stopwatch::class)->timers, 'Incomplete drain or lingering timer');
        if ($case === 'observed') {
            check($events === [array_slice($ids, 0, 5), [$ids[5]]], 'Missing or repeated migration events');
        }
    }
} finally {
    Carbon::setTestNow();
}

echo "PASS $client lazy migration history, encrypted delivery, retries and listener snapshots\n";
