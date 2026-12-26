<?php

declare(strict_types=1);

use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Events\JobReleased;
use Laravel\Horizon\Events\JobReserved;
use Laravel\Horizon\Repositories\RedisMetricsRepository;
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
    public function __construct(private array $labels = []) {}

    public function tags(): array
    {
        return $this->labels;
    }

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
    'id-queue.inline_metrics' => in_array('--inline', $argv, true),
    'queue.connections.timed' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'timed', 'retry_after' => 60,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$listenerClass = \Laravel\Horizon\Listeners\MarkJobAsComplete::class;
if (hash_file('sha256', (new ReflectionClass($listenerClass))->getFileName())
    === 'ea19483f7e4bd01a25d47d616bd09b0abac3fe85ca2902f54d20694c4d28d5d0') {
    check((app($listenerClass) instanceof \IdQueue\InlineHorizonCompletion) === in_array('--inline', $argv, true),
        'Unexpected Horizon completion listener');
}
$q = app('queue')->connection('timed');
$watch = app(Stopwatch::class);
$metrics = app(MetricsRepository::class);
$redis = app('redis')->connection('horizon');
$counts = static function (int $expected) use ($metrics): void {
    check($metrics->throughputForQueue('timed') === $expected, "Expected $expected queue completions");
    check($metrics->throughputForJob(TimedJob::class) === $expected, "Expected $expected job completions");
    if ($expected > 0) {
        check(in_array('timed', $metrics->measuredQueues(), true), 'Missing completed queue index');
        check(in_array(TimedJob::class, $metrics->measuredJobs(), true), 'Missing completed job index');
        check($metrics->runtimeForQueue('timed') === $metrics->runtimeForJob(TimedJob::class),
            'Job and queue timers diverged');
    }
};

$id = $q->push(new TimedJob);
$job = $q->pop();
check(isset($watch->timers[$id]), 'Timer not started');
$job->release(0);
check(! isset($watch->timers[$id]), 'Released job retained timer until another worker handled it');
$counts(0);

$old = $q->pop();
Carbon::setTestNow(Carbon::now()->addSeconds(65));
$live = $q->pop();
Carbon::setTestNow();
check($live->getJobId() === $id && $live->attempts() === 3, 'Expired reservation did not reappear');
$old->delete();
check(isset($watch->timers[$id]), 'Stale acknowledgement forgot a newer timer');
$counts(0);
$live->fire();
check(! isset($watch->timers[$id]), 'Completed job retained timer');
$counts(1);
$live->delete();
$counts(1);

$id = $q->push(new TimedJob);
$q->pop()->fail(new RuntimeException('Expected failure'));
check(! isset($watch->timers[$id]), 'Failed job retained timer');
$counts(1);

// Rebuild both metric indexes and restore an expired dashboard record without
// counting the job twice as it moves between the fast and ordinary listeners.
$done = 1;
$tags = app(TagRepository::class);
foreach (['untagged', 'unmonitored', 'monitored', 'expired', 'expired-untagged'] as $case) {
    if ($case === 'monitored') {
        $tags->monitor('timers:watched');
    }
    $tagged = ! str_ends_with($case, 'untagged');
    $id = $q->push(new TimedJob($tagged ? ['timers:watched'] : []));
    $job = $q->pop();
    if (str_starts_with($case, 'expired')) {
        $redis->expire($id, 0);
    }
    $redis->del('measured_queues', 'measured_jobs');
    $job->fire();
    check(! isset($watch->timers[$id]), "Timer retained for $case");
    check($redis->hget($id, 'status') === 'completed', "No completion for $case");
    check(is_numeric($redis->zscore('monitored_jobs', $id)) === in_array($case, ['monitored', 'expired'], true),
        "Incorrect monitoring for $case");
    $counts(++$done);
}

// An application's later listener can throw after Horizon has counted the job.
$id = $q->push(new TimedJob);
$app['events']->listen(JobDeleted::class, static function (JobDeleted $event) use ($id): void {
    if ($event->payload->id() === $id) {
        throw new RuntimeException('After completion');
    }
});
try {
    $q->pop()->fire();
    throw new LogicException('Expected completion listener failure');
} catch (RuntimeException $error) {
    check($error->getMessage() === 'After completion', 'Unexpected completion error');
}
check(! isset($watch->timers[$id]), 'Completion listener failure retained timer');
$counts(++$done);

// Container replacements must still control both the sample and its destination.
$customWatch = new class extends Stopwatch {
    public int $calls = 0;

    public function check($key): float
    {
        $this->calls++;

        return 123.45;
    }
};
$app->instance(Stopwatch::class, $customWatch);
$total = $done * $metrics->runtimeForQueue('timed');
$id = $q->push(new TimedJob);
$q->pop()->fire();
$counts(++$done);
check($customWatch->calls === 1 && ! isset($customWatch->timers[$id]), 'Custom stopwatch skipped or checked twice');
check(abs($done * $metrics->runtimeForQueue('timed') - $total - 123.45) < 1e-7, 'Wrong custom stopwatch sample');
$app->instance(Stopwatch::class, $watch);

// A custom repository alone must also disable inline updates.
$customMetrics = new class(app('redis')) extends RedisMetricsRepository {
    public array $samples = [];

    public function incrementQueue($queue, $runtime)
    {
        $this->samples[] = [$queue, $runtime];
    }

    public function incrementJob($job, $runtime)
    {
        $this->samples[] = [$job, $runtime];
    }
};
$app->instance(MetricsRepository::class, $customMetrics);
$id = $q->push(new TimedJob);
$q->pop()->fire();
$sample = $customMetrics->samples[0][1] ?? null;
check(is_numeric($sample) && $customMetrics->samples === [['timed', $sample], [TimedJob::class, $sample]],
    'Custom metrics bypassed or duplicated');
check(! isset($watch->timers[$id]), 'Custom repository retained a timer');
$counts($done);
$app->instance(MetricsRepository::class, $metrics);
$q->push(new TimedJob);
$q->pop()->fire();
$counts(++$done);
echo "Horizon successful delivery counters, fallback and timer cleanup passed\n";

// Apply the same known times to the listener and to Horizon's two stock
// updates. The random prefix keeps the counters and indexes isolated.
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

// A later application provider may supply a transient listener. Its factory
// must run only after the dashboard record has been completed.
$calls = 0;
$id = $q->push(new TimedJob);
$app->bind(\Laravel\Horizon\Listeners\UpdateJobMetrics::class,
    static function () use (&$calls, $id, $redis, $metrics, $watch) {
        check($redis->hget($id, 'status') === 'completed', 'Custom metric listener resolved before completion');
        $calls++;

        return new \Laravel\Horizon\Listeners\UpdateJobMetrics($metrics, $watch);
    });
$q->pop()->fire();
check($calls === 1 && ! isset($watch->timers[$id]), 'Late metric listener binding lost or called twice');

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
