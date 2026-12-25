<?php

// REDIS_PORT=16382 REDIS_CLIENT=phpredis php tests/dashboard.php /path/to/horizon
// Repeat with REDIS_CLIENT=predis. Requires a stock Horizon checkout with Testbench.
use IdQueue\Codec;
use IdQueue\DashboardRepository;
use Illuminate\Http\Request;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Events\JobsMigrated;
use Laravel\Horizon\Http\Controllers\FailedJobsController;
use Laravel\Horizon\Http\Controllers\JobsController;
use Laravel\Horizon\Http\Controllers\MonitoringController;
use Laravel\Horizon\Http\Controllers\RetryController;
use Laravel\Horizon\JobPayload;
use Laravel\Horizon\Repositories\RedisJobRepository;

use function Orchestra\Testbench\container;

final class DashboardProbe
{
    public function __construct(public string $tag, private string $message)
    {
    }

    public function tags(): array
    {
        return [$this->tag];
    }

    public function handle(): void
    {
    }
}

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }

    $GLOBALS['checks']++;
}

function readable(string $json, DashboardProbe $probe): array
{
    $body = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
    check($body['data']['command'] === serialize($probe) && $body['tags'] === $probe->tags(), 'Changed command or tags');

    return $body;
}

function inspectJob(string $id, DashboardProbe $probe, string $codec, string $status, string $retention): array
{
    $store = app('redis')->connection('horizon');
    $raw = $store->hget($id, 'payload');
    if ($codec === 'json') {
        readable($raw, $probe);
    } else {
        check(Codec::compression($raw) === $codec, "Unexpected storage codec for $id ($status)");
        check(strlen($raw) < strlen(serialize($probe)), "Oversized frame for $status");
    }
    $ttl = $store->ttl($id);
    $expected = config("horizon.trim.$retention") * 60;
    check($ttl >= $expected - 5 && $ttl <= $expected + 1, "$retention TTL $ttl, expected $expected");

    $record = app(JobRepository::class)->getJobs([$id])->sole();
    check($record->status === $status && $record->id === $id, "Expected $id to be $status");
    check(! property_exists($record, 'iq_attempts'), 'Dashboard leaked internal metadata');
    $body = readable($record->payload, $probe);
    $show = app(JobsController::class)->show($id);
    check($show['payload']->data->command === serialize($probe), 'Jobs controller received binary data');

    return $body;
}

function metricsFor(string $queue): array
{
    $metrics = app(MetricsRepository::class);

    return [
        'jobCount' => $metrics->throughputForJob(DashboardProbe::class),
        'queueCount' => $metrics->throughputForQueue($queue),
        'jobRuntime' => $metrics->runtimeForJob(DashboardProbe::class),
        'queueRuntime' => $metrics->runtimeForQueue($queue),
    ];
}

$checks = 0;
check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass the Horizon root path');
check(getenv('REDIS_PORT') === '16382', 'Use a dedicated disposable Redis on loopback port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

// Never flush the database. Each invocation uses fresh queue and Horizon namespaces.
$prefix = 'probe_'.bin2hex(random_bytes(8));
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
foreach (['default', 'horizon'] as $name) {
    $config = config("database.redis.$name");
    check($config['host'] === '127.0.0.1' && (int) $config['port'] === 16382 && empty($config['url']), 'Unsafe Redis target');
}
check(config('database.redis.options.prefix') === "$prefix:queue:" &&
    config('database.redis.horizon.options.prefix') === "$prefix:horizon:", 'Missing isolated prefixes');

$client = config('database.redis.client');
$manager = app('queue');
$redis = app('redis')->connection('default');
$dashboard = app('redis')->connection('horizon');

config([
    'id-queue.dashboard' => true,
    'horizon.trim.pending' => 17,
    'horizon.trim.completed' => 22,
    'horizon.trim.failed' => 43,
    'horizon.trim.monitored' => 66,
    'horizon.silenced_tags' => ['quiet'],
]);
$app->register(\IdQueue\ServiceProvider::class);
$jobs = app(JobRepository::class);
check($jobs instanceof DashboardRepository, 'Opt-in Horizon repository missing');
$tags = app(TagRepository::class);
$text = str_repeat("café / SKU-235 \0\"size\"\n", 400);
$stock = $manager->connection('redis');
$normal = new DashboardProbe('stock', $text);
$stockId = $stock->push($normal);
inspectJob($stockId, $normal, 'json', 'pending', 'pending');
$stock->pop()->fire();
inspectJob($stockId, $normal, 'json', 'completed', 'completed');

$migrations = [];
$app['events']->listen(JobsMigrated::class, function (JobsMigrated $event) use (&$migrations, $dashboard) {
    foreach ($event->payloads as $payload) {
        $migrations[$payload->id()] = [
            $dashboard->hget($payload->id(), 'status'),
            $dashboard->hget($payload->id(), 'payload'),
        ];
    }
});

foreach (['zstd', 'lz4'] as $codec) {
    $name = "dashboard-$codec";
    config(["queue.connections.$name" => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => $name,
        'codec' => $codec, 'threshold' => 1024, 'retry_after' => 90,
    ]]);
    $queue = $manager->connection($name);
    $probe = new DashboardProbe("shop:$codec", $text);
    $before = metricsFor($name);
    $id = $queue->push($probe);
    inspectJob($id, $probe, $codec, 'pending', 'pending');
    readable($jobs->getPending()->firstWhere('id', $id)->payload, $probe);
    $initial = $dashboard->hget($id, 'payload');
    check([$initial] === $redis->hvals($queue->getQueue(null).':bodies'), 'Queue and dashboard frames differ');
    $first = $queue->pop();
    check(inspectJob($id, $probe, $codec, 'reserved', 'pending')['attempts'] === 1, 'Wrong reservation attempt');
    $first->release(0);
    inspectJob($id, $probe, $codec, 'pending', 'pending');
    $second = $queue->pop();
    [$status, $migrated] = $migrations[$id];
    check($status === 'pending' && Codec::compression($migrated) === $codec, 'Migration changed dashboard representation');
    check(inspectJob($id, $probe, $codec, 'reserved', 'pending')['attempts'] === 2, 'Retry attempts lost');
    check($migrated === $initial && $dashboard->hget($id, 'payload') === $initial, 'Reservation rewrote frame');
    check(metricsFor($name) === $before, 'Release changed throughput or runtime');
    usleep(3000);
    $second->fire();
    $after = metricsFor($name);
    check($after['jobCount'] === $before['jobCount'] + 1, 'Job throughput did not increment exactly once');
    check($after['queueCount'] === $before['queueCount'] + 1, 'Queue throughput did not increment exactly once');
    check($after['queueRuntime'] >= 2 && $after['jobRuntime'] > 0, 'Missing positive runtime');
    $previousTotal = $before['jobRuntime'] * $before['jobCount'];
    $newTotal = $after['jobRuntime'] * $after['jobCount'];
    check(abs($newTotal - $previousTotal - $after['queueRuntime']) < 0.5, 'Queue and job runtimes diverged');
    inspectJob($id, $probe, $codec, 'completed', 'completed');
    readable($jobs->getCompleted()->firstWhere('id', $id)->payload, $probe);
    check($jobs->findFailed($id) === null, 'Completed job appears failed');

    // Expire only our own dashboard hash, simulating a delay longer than pending retention.
    $expired = $queue->later(0, $probe);
    $dashboard->expire($expired, 0);
    check($jobs->getJobs([$expired])->isEmpty(), 'Test hash did not expire');
    $resumed = $queue->pop();
    check(inspectJob($expired, $probe, $codec, 'reserved', 'pending')['attempts'] === 1, 'Missing restored attempts');
    $resumed->fire();
    inspectJob($expired, $probe, $codec, 'completed', 'completed');

    // A non-monitored job can also outlive its pending dashboard hash.
    $slowId = $queue->push($probe);
    $slow = $queue->pop();
    $dashboard->expire($slowId, 0);
    check($jobs->getJobs([$slowId])->isEmpty(), 'Reserved unmonitored hash did not expire');
    $slow->fire();
    $slowBody = inspectJob($slowId, $probe, $codec, 'completed', 'completed');
    check($slowBody['attempts'] === 1, 'Restored unmonitored job lost its attempt count');
    readable($jobs->getCompleted()->firstWhere('id', $slowId)->payload, $probe);

    // A delayed migration notification may arrive after a second worker reserves or completes.
    $race = new DashboardProbe("lease:$codec", $text);
    $raceId = $queue->push($race);
    $stale = $queue->pop();
    $late = (new JobsMigrated([$stale->getReservedJob()]))->connection($name)->queue($name);
    Carbon::setTestNow(Carbon::now()->addSeconds(91));
    try {
        $live = $queue->pop();
    } finally {
        Carbon::setTestNow();
    }
    check($live && $live->getJobId() === $raceId && $live->attempts() === 2, 'Lease did not expire');
    $app['events']->dispatch($late);
    $reserved = inspectJob($raceId, $race, $codec, 'reserved', 'pending');
    check($reserved['attempts'] === 2, 'Stale migration displaced a newer reservation');
    $live->fire();
    $app['events']->dispatch($late);
    $complete = inspectJob($raceId, $race, $codec, 'completed', 'completed');
    check($complete['attempts'] === 2, 'Stale migration displaced a completed attempt');
    $stale->fail(new RuntimeException('Expired worker failed after newer completion'));
    $survivor = inspectJob($raceId, $race, $codec, 'completed', 'completed');
    check($survivor['attempts'] === 2 && $jobs->findFailed($raceId) === null, 'Stale failure replaced successful job');
    check(! $jobs->getFailed()->contains('id', $raceId), 'Expired worker polluted failed index');

    $tags->monitor($probe->tag);
    $monitored = $queue->later(0, $probe);
    $queue->pop()->fire();
    inspectJob($monitored, $probe, $codec, 'completed', 'monitored');
    $request = Request::create('/', 'GET', ['tag' => $probe->tag]);
    $page = app(MonitoringController::class)->paginate($request);
    check($page['total'] === 1 && $page['jobs']->sole()->payload->data->command === serialize($probe), 'Monitoring page mismatch');

    // A monitored job can outlive its dashboard entry between reservation and completion.
    $longId = $queue->push($probe);
    $long = $queue->pop();
    $dashboard->expire($longId, 0);
    check($jobs->getJobs([$longId])->isEmpty(), 'Reserved dashboard hash did not expire');
    $long->fire();
    $restored = inspectJob($longId, $probe, $codec, 'completed', 'monitored');
    check($restored['attempts'] === 1, 'Long-running monitored job lost its attempt count');
    check(app(MonitoringController::class)->paginate($request)['jobs']->contains('id', $longId), 'Missing restored monitored job');

    $quiet = new DashboardProbe('quiet', $text);
    $hidden = $queue->push($quiet);
    $queue->pop()->fire();
    inspectJob($hidden, $quiet, $codec, 'completed', 'completed');
    readable($jobs->getSilenced()->firstWhere('id', $hidden)->payload, $quiet);
    check(! $jobs->getCompleted()->contains('id', $hidden), 'Silenced job leaked into completed list');

    $beforeFailure = metricsFor($name);
    $failed = $queue->push($probe);
    $queue->pop()->fail(new RuntimeException('Dashboard test failure'));
    check(metricsFor($name) === $beforeFailure, 'Failed attempt changed throughput or runtime');
    inspectJob($failed, $probe, $codec, 'failed', 'failed');
    readable($jobs->findFailed($failed)->payload, $probe);
    $failedController = app(FailedJobsController::class);
    check($failedController->index($request)['jobs']->sole()->payload->data->command === serialize($probe), 'Failed tag filter lost command');
    app(RetryController::class)->store($failed);
    $retry = $queue->pop();
    check($retry && $retry->payload()['retry_of'] === $failed && $retry->attempts() === 1, 'Retry linkage failed');
    $retry->fire();
    inspectJob($retry->getJobId(), $probe, $codec, 'completed', 'monitored');
    $reference = $failedController->show($failed)['retried_by']->sole();
    check($reference->id === $retry->getJobId() && $reference->status === 'completed', 'Missing retry reference');

    // Simulate a failed job written before dashboard compression was enabled.
    $old = new RedisJobRepository(app('redis'));
    $legacy = json_decode($jobs->getJobs([$failed])->sole()->payload, true, flags: JSON_THROW_ON_ERROR);
    $legacy['id'] = $legacy['uuid'] = $legacyId = (string) Illuminate\Support\Str::uuid();
    $old->failed(new RuntimeException('Legacy failure'), $name, $name, new JobPayload(json_encode($legacy, JSON_THROW_ON_ERROR)));
    inspectJob($legacyId, $probe, 'json', 'failed', 'failed');
    readable($jobs->findFailed($legacyId)->payload, $probe);
    $mixed = $jobs->getJobs([$stockId, 'missing', $legacyId, $id], 7);
    check($mixed->pluck('index')->all() === [7, 8, 9], 'Mixed record indexes changed');
    check($mixed->pluck('id')->all() === [$stockId, $legacyId, $id], 'Mixed record order changed');
    $recent = $jobs->getRecent();
    readable($recent->firstWhere('id', $stockId)->payload, $normal);
    readable($recent->firstWhere('id', $id)->payload, $probe);
    check($queue->size() === 0, 'Queue did not drain');
    echo "PASS $client dashboard $codec\n";
}
// Boot the provider in dual-reader mode while both formats are still stored.
config(['id-queue.dashboard' => 'read']);
$app->register(\IdQueue\ServiceProvider::class, true);
$reader = app(JobRepository::class);
check($reader instanceof DashboardRepository && $reader !== $jobs, 'Reader-only binding missing');
readable($reader->findFailed($failed)->payload, $probe);
$readProbe = new DashboardProbe('read-only', $text);
$readId = $queue->push($readProbe);
inspectJob($readId, $readProbe, 'json', 'pending', 'pending');
$readJob = $queue->pop();
inspectJob($readId, $readProbe, 'json', 'reserved', 'pending');
$readJob->fire();
inspectJob($readId, $readProbe, 'json', 'completed', 'completed');
$records = $reader->getJobs([$id, $legacyId, $readId]);
check($records->count() === 3, 'Dual reader omitted a payload');
readable($records[0]->payload, $probe);
readable($records[1]->payload, $probe);
readable($records[2]->payload, $readProbe);
echo "PASS $client reader-only dashboard\n";
echo "PASS $checks checks\n";
