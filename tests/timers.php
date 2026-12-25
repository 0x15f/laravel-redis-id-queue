<?php

declare(strict_types=1);

use Illuminate\Support\Carbon;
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
