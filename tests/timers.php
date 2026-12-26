<?php

declare(strict_types=1);

use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Events\JobReleased;
use Laravel\Horizon\Events\JobReserved;
use Laravel\Horizon\Stopwatch;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

check(getenv('REDIS_PORT') === '16382' && isset($argv[1]), 'Use disposable Redis and pass the Horizon checkout');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class TimedJob
{
    public function handle(): void {}
}

$prefix = 'timers_'.bin2hex(random_bytes(10));
foreach ([
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
    'QUEUE_CONNECTION' => 'redis',
    'CACHE_STORE' => 'array',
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
config([
    'id-queue.dashboard' => true,
    'queue.connections.timed' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'timed', 'retry_after' => 60,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$q = app('queue')->connection('timed');
$watch = app(Stopwatch::class);

$id = $q->push(new TimedJob);
$job = $q->pop();
check(isset($watch->timers[$id]), 'Timer not started');
$job->release(0);
check(! isset($watch->timers[$id]), 'Released job retained timer until another worker handled it');

$old = $q->pop();
Carbon::setTestNow(Carbon::now()->addSeconds(65));
$live = $q->pop();
Carbon::setTestNow();
check($live->getJobId() === $id && $live->attempts() === 3, 'Expired reservation did not reappear');
$old->delete();
check(isset($watch->timers[$id]), 'Stale acknowledgement forgot a newer timer');
$live->fire();
check(! isset($watch->timers[$id]), 'Completed job retained timer');

// Apply the same known times to the listener and to Horizon's two stock
// updates. The random prefix keeps the counters and indexes isolated.
$metrics = app(MetricsRepository::class);
$redis = app('redis')->connection('horizon');
$clock = new class extends Stopwatch {
    public float $elapsed;

    public function check($key): float
    {
        return $this->elapsed;
    }
};
$listener = new \IdQueue\HorizonMetrics($metrics, $clock);
$id = $q->push(new TimedJob);
$job = $q->pop();
$event = new JobDeleted($job, $job->getReservedJob());
$keys = ['queue:timed', 'job:'.TimedJob::class, 'queue:reference', 'job:reference'];
foreach ([[], ['throughput' => 3], ['runtime' => 23.5], ['throughput' => 5, 'runtime' => 3.25]] as $seed) {
    foreach ($keys as $key) {
        $redis->del($key);
        foreach ($seed as $field => $value) {
            $redis->hset($key, $field, $value);
        }
    }
    $count = $seed['throughput'] ?? 0;
    $mean = $seed['runtime'] ?? null;
    foreach ([12.5, 0.0, 77.13] as $elapsed) {
        $redis->del('measured_jobs', 'measured_queues');
        $clock->start($id);
        $clock->elapsed = $elapsed;
        $listener->handle($event);
        check(! isset($clock->timers[$id]), 'Updated metrics retained the timer');
        check(in_array('timed', $metrics->measuredQueues(), true), 'Missing queue index after update');
        check(in_array(TimedJob::class, $metrics->measuredJobs(), true), 'Missing job index after update');

        $metrics->incrementQueue('reference', $elapsed);
        $metrics->incrementJob('reference', $elapsed);
        $mean = $mean === null ? $elapsed : ($count * $mean + $elapsed) / ($count + 1);
        $count++;
        foreach ([0, 1] as $i) {
            $actual = $redis->hmget($keys[$i], ['throughput', 'runtime']);
            check($actual === $redis->hmget($keys[$i + 2], ['throughput', 'runtime']), 'Metric differs from Horizon');
            [$throughput, $runtime] = array_values($actual);
            check((int) $throughput === $count && abs((float) $runtime - $mean) < 1e-8, 'Wrong running average');
        }
    }
}
$job->fire();
echo "Horizon metric values and measured index recovery passed\n";

// A legacy push must not affect tags on a later raw retry in the same process.
final class TaggedLegacyJob
{
    public function tags(): array
    {
        return ['must-not-leak'];
    }

    public function handle(): void {}
}

config(['queue.connections.legacy-timed' => [
    'driver' => 'horizon-id', 'migration' => 'legacy', 'queue' => 'legacy-timed',
]]);
$legacy = app('queue')->connection('legacy-timed');
$tagged = new TaggedLegacyJob;
$weak = WeakReference::create($tagged);
$legacy->push($tagged);
unset($tagged);
gc_collect_cycles();
check($weak->get() === null, 'Retained a previous JSON job');
$rawId = $q->push(new TimedJob);
$raw = $q->pop();
$retry = $raw->getRawBody();
$raw->fire();
$legacy->pushRaw($retry);
$legacyJob = $legacy->pop();
$legacyJob->release(0);
check(! isset($watch->timers[$legacyJob->getJobId()]), 'Retained a JSON timer after release');
$rawJob = $legacy->pop();
check($rawJob->getJobId() === $rawId && ! in_array('must-not-leak', $rawJob->payload()['tags'] ?? [], true),
    'Raw retry reused previous job tags');
$rawJob->fire();
$legacy->pop()->fire();
check($legacy->size() === 0, 'JSON jobs did not drain');

$legacyId = $legacy->push(new TimedJob);
$obsolete = $legacy->pop();
$replacement = $watch->timers[$legacyId] + 1;
$watch->timers[$legacyId] = $replacement;
$obsolete->release(0);
check(($watch->timers[$legacyId] ?? null) === $replacement, 'Stale JSON release removed a newer timer');
$watch->forget($legacyId);
$legacy->pop()->fire();

foreach ([JobReleased::class, JobReserved::class] as $event) {
    $id = $q->push(new TimedJob);
    $app['events']->listen($event, static function (): void {
        throw new RuntimeException('Listener failure');
    });
    try {
        $q->pop()->release(10);
        throw new LogicException('Expected listener failure');
    } catch (RuntimeException $error) {
        check($error->getMessage() === 'Listener failure', 'Unexpected listener error');
    }
    check(! isset($watch->timers[$id]), "Listener failure retained a timer on $event");
    $q->clear();
}

echo "Horizon release, stale lease and listener timer cleanup passed\n";
