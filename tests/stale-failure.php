<?php

use Illuminate\Bus\Batchable;
use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\ManuallyFailedException;
use Illuminate\Queue\TimeoutExceededException;
use Illuminate\Queue\WorkerOptions;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

check(getenv('REDIS_PORT') === '16382', 'Use isolated Redis port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class FailureProbe
{
    use Batchable;

    public static int $callbacks = 0;
    public static bool $shouldThrow = false;

    public function handle(): void
    {
        if (self::$shouldThrow) {
            throw new RuntimeException('Worker lost its lease');
        }
    }

    public function failed(?Throwable $error): void
    {
        self::$callbacks++;
        if ($error?->getMessage() === 'throw callback') {
            throw new LogicException('callback failed');
        }
    }
}

$prefix = 'lease_'.bin2hex(random_bytes(8));
foreach ([
    'QUEUE_CONNECTION' => 'redis',
    'CACHE_STORE' => 'array',
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
check(config('database.redis.default.host') === '127.0.0.1'
    && (int) config('database.redis.default.port') === 16382
    && empty(config('database.redis.default.url'))
    && config('database.redis.options.prefix') === "$prefix:queue:"
    && config('database.redis.horizon.options.prefix') === "$prefix:horizon:", 'Unsafe Redis target');
$compact = ($argv[2] ?? '') === 'compact';
config([
    'id-queue.dashboard' => $compact,
    'database.connections.failure_test' => ['driver' => 'sqlite', 'database' => ':memory:'],
    'database.connections.batch_test' => ['driver' => 'sqlite', 'database' => ':memory:'],
    'queue.batching.database' => 'batch_test',
    'queue.failed' => ['driver' => 'database-uuids', 'database' => 'failure_test', 'table' => 'failed_jobs'],
]);
$app->register(\IdQueue\ServiceProvider::class);
$db = app('db')->connection('failure_test');
$batches = app('db')->connection('batch_test');
$db->statement('create table failed_jobs (uuid text, attempts integer)');
$events = [];
$app['events']->listen(JobFailed::class, function (JobFailed $event) use (&$events, $db) {
    $events[] = $event;
    $db->table('failed_jobs')->insert(['uuid' => $event->job->uuid(), 'attempts' => $event->job->attempts()]);
});

foreach (['redis-id', 'horizon-id'] as $driver) {
    $name = "$driver-stale";
    config(["queue.connections.$name" => [
        'driver' => $driver,
        'connection' => 'default',
        'queue' => $name,
        'retry_after' => 90,
        'dashboard_receipts' => $compact && $driver === 'horizon-id',
    ]]);
    $queue = app('queue')->connection($name);
    $events = [];
    FailureProbe::$callbacks = 0;
    $id = $queue->push(new FailureProbe);
    $stale = $queue->pop();
    Carbon::setTestNow(Carbon::now()->addSeconds(91));
    $current = $queue->pop();
    Carbon::setTestNow();
    check($current && $current->attempts() === 2, 'Job not reclaimed');

    FailureProbe::$shouldThrow = true;
    try {
        app('queue.worker')->process($name, $stale, new WorkerOptions(sleep: 0, maxTries: 1));
        throw new LogicException('Expected worker exception');
    } catch (RuntimeException $e) {
        check($e->getMessage() === 'Worker lost its lease', 'Unexpected worker exception');
    } finally {
        FailureProbe::$shouldThrow = false;
    }
    check(! $stale->acknowledged && $current->attempts() === 2 && $queue->reservedSize() === 1, 'Lost current lease');
    check(FailureProbe::$callbacks === 0 && ! $events && ! $db->table('failed_jobs')->where('uuid', $id)->exists(),
        'A stale worker invoked failed hooks or wrote to failed_jobs');
    $current->fire();
    check($queue->size() === 0, 'Replacement worker did not finish');
    if ($driver === 'horizon-id') {
        check(app(JobRepository::class)->getJobs([$id])->sole()->status === 'completed', 'Stale Horizon failure');
    }

    $queue->push(new FailureProbe);
    $manual = $queue->pop();
    $manual->fail();
    $manual->fail();
    check(FailureProbe::$callbacks === 1 && count($events) === 1 && $events[0]->exception instanceof ManuallyFailedException,
        'Manual failure missing or duplicated');

    $timeoutId = $queue->push(new FailureProbe);
    $timeout = $queue->pop();
    $db->beginTransaction();
    $db->beginTransaction();
    $batches->beginTransaction();
    $timeout->fail(TimeoutExceededException::forJob($timeout));
    check($batches->transactionLevel() === 0, 'Timeout skipped the batch transaction rollback');
    check($db->transactionLevel() === 0 && $db->table('failed_jobs')->where('uuid', $timeoutId)->count() === 1,
        'Timeout rollback did not precede failure logging');

    $queue->push(new FailureProbe);
    try {
        $queue->pop()->fail(new RuntimeException('throw callback'));
        throw new RuntimeException('Expected callback exception');
    } catch (LogicException $e) {
        check($e->getMessage() === 'callback failed', 'Unexpected callback exception');
    }
    check(FailureProbe::$callbacks === 3 && count($events) === 3 && $events[2]->exception->getMessage() === 'throw callback',
        'Exception in failed hook suppressed JobFailed');
    check(! $queue->getConnection()->hlen($queue->getQueue($name).':receipts'), 'Receipt was not cleaned');
}
echo "Stale failure fencing, worker callbacks, manual failure, timeout rollback and failed hook exceptions passed\n";
