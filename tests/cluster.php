<?php

// Run with REDIS_CLIENT=phpredis or predis against the disposable CI cluster.
use IdQueue\Codec;
use IdQueue\DashboardReceipts;
use IdQueue\DashboardRepository;
use IdQueue\ServiceProvider;
use IdQueue\Store;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Horizon;
use Laravel\Horizon\Http\Controllers\JobsController;
use Laravel\Horizon\Stopwatch;

use function Orchestra\Testbench\container;

final class ClusterProbe
{
    public static int $runs = 0;

    public function __construct(public string $body) {}

    public function handle(): void
    {
        self::$runs++;
    }
}

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
    $GLOBALS['checks']++;
}

$checks = 0;
$client = getenv('REDIS_CLIENT') ?: 'phpredis';
check(in_array($client, ['phpredis', 'predis'], true), 'Unsupported Redis client');
check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass the Horizon checkout path');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

$prefix = 'cluster_'.bin2hex(random_bytes(12));
foreach ([
    'QUEUE_CONNECTION' => 'redis',
    'CACHE_STORE' => 'array',
    'REDIS_CLIENT' => $client,
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PORT' => '17400',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $error): never {
    fwrite(STDERR, $error.PHP_EOL);
    exit(1);
});

$seeds = [];
$nodes = [];
foreach ([17400, 17401, 17402] as $port) {
    $seeds[] = ['host' => '127.0.0.1', 'port' => $port];
    $nodes[$port] = new Redis;
    $nodes[$port]->connect('127.0.0.1', $port, 2);
}
$seed = $nodes[17400];
$slots = $seed->rawCommand('CLUSTER', 'SLOTS');
check(is_array($slots) && count($slots) >= 3, 'Expected three Redis Cluster primaries');
config([
    'database.redis' => [
        'client' => $client,
        'options' => ['cluster' => 'redis', 'prefix' => "$prefix:queue:"],
        'clusters' => [
            'jobs' => $seeds,
            'other' => $seeds + ['options' => ['prefix' => "$prefix:other:"]],
            'wrong_db' => array_map(fn ($seed) => $seed + ['database' => 1], $seeds),
            'wrong_params' => $seeds + ['options' => ['parameters' => ['database' => 1]]],
            'invalid' => $seeds + ['options' => ['prefix' => '{}:']],
            'compressed' => $seeds + ['options' => ['compression' => Redis::COMPRESSION_ZSTD]],
        ],
    ],
    'horizon.use' => 'jobs',
    'id-queue.dashboard' => true,
    'id-queue.inline_metrics' => in_array('--inline', $argv, true),
    'id-queue.inline_push' => in_array('--inline', $argv, true),
    'id-queue.inline_ack' => in_array('--inline', $argv, true),
    'id-queue.reuse_pending' => true,
]);
Horizon::use('jobs');
$app->forgetInstance('redis');
$app->register(ServiceProvider::class);
$redis = app('redis')->connection('jobs');
$dashboard = app('redis')->connection('horizon');
check($redis->isCluster() && $dashboard->isCluster(), 'Standalone fallback detected');
check(\IdQueue\PendingFrame::key($dashboard, 'probe') === null, 'Cannot copy from a clustered dashboard');
$jobs = app(JobRepository::class);
$metrics = app(MetricsRepository::class);
$watch = app(Stopwatch::class);
$completed = 0;
check($jobs instanceof DashboardRepository, 'Missing compact repository');
$dashboardPrefix = config('horizon.prefix');
check(str_contains($dashboardPrefix, '{'.$prefix.':horizon:}'), 'Missing Horizon slot tag');

function expectInvalid(string $connection, bool $isDashboard, string $message): void
{
    $transport = app('redis')->connection($connection);
    try {
        ServiceProvider::validateTransport($transport, $isDashboard);
    } catch (InvalidArgumentException $error) {
        check(str_contains($error->getMessage(), $message), 'Unexpected rejection: '.$error->getMessage());

        return;
    }

    throw new RuntimeException("Expected rejection of unsafe cluster connection $connection");
}

expectInvalid('jobs', true, 'Horizon');
expectInvalid('wrong_db', false, 'database 0');
expectInvalid('wrong_params', false, 'database 0');
expectInvalid('invalid', false, 'prefix');
if ($client === 'phpredis') {
    expectInvalid('compressed', false, 'compression');
}

foreach (['redis-id', 'horizon-id'] as $driver) {
    config(["queue.connections.$driver" => [
        'driver' => $driver,
        'connection' => 'jobs',
        'codec' => 'zstd',
        'retry_after' => 90,
        'mirror_bodies' => $driver === 'horizon-id',
        'sparse_attempts' => $driver === 'horizon-id',
        'idle_probe' => true,
        'dashboard_receipts' => $driver === 'horizon-id',
        'queue' => 'default',
    ]]);
    $queue = app('queue')->connection($driver);
    $other = app('redis')->connection('other');
    $otherKey = $queue->getQueue("unrelated-$driver");
    $other->hset($otherKey.':bodies', 'sentinel', 'untouched');
    $targets = [];
    for ($i = 0; count($targets) < 3 && $i < 100; $i++) {
        $name = "$driver-$i";
        $base = "$prefix:queue:".$queue->getQueue($name);
        $slot = $seed->rawCommand('CLUSTER', 'KEYSLOT', $base);
        foreach ($slots as [$low, $high, $owner]) {
            if ($low <= $slot && $slot <= $high) {
                $targets[$owner[1]] = [$name, $base, $slot];
                break;
            }
        }
    }
    check(count($targets) === 3, 'Queues did not target three primaries');

    foreach ($targets as $port => [$name, $base, $slot]) {
        foreach ([':bodies', ':attempts', ':delayed', ':reserved', ':leases', ':mirror', ':notify', ':quarantine', ':receipts', ':receipt-due'] as $suffix) {
            check($seed->rawCommand('CLUSTER', 'KEYSLOT', $base.$suffix) === $slot, "Wrong slot for $suffix");
        }
        $idleStore = new Store($redis, $queue->getQueue($name));
        check($idleStore->stillIdle() === \IdQueue\Script::standardKeys($redis), 'Unexpected idle probe routing');
        for ($i = 0; $i < 4; $i++) {
            check($queue->pop($name) === null, 'Unexpected clustered backlog');
        }
        $probe = new ClusterProbe(str_repeat("item-$name\0", 500));
        $id = $queue->push($probe, '', $name);
        check(! $idleStore->stillIdle(), 'Cluster probe ignored the prefixed ready key');
        check($nodes[$port]->lLen($base) === 1, 'Ready key missing on expected primary');
        check($nodes[$port]->hLen($base.':bodies') === 1, 'Payload missing on expected primary');
        check($nodes[$port]->hLen($base.':attempts') === (int) ($driver === 'redis-id'), 'Unexpected initial counter');
        if ($driver === 'horizon-id') {
            $node = $nodes[$port];
            $original = $node->hGetAll($base.':bodies');
            check($node->hGetAll($base.':mirror') === $original, 'Mirror missing on expected primary');
            // Simulate losing our isolated payload hash before the first reservation.
            $node->del($base.':bodies');
            check($queue->allPendingJobs()->contains('queue', $name), 'Queue missing from discovery during mirror recovery');
            $dashboardSlot = $seed->rawCommand('CLUSTER', 'KEYSLOT', $dashboardPrefix.$id);
            check($dashboardSlot === $seed->rawCommand('CLUSTER', 'KEYSLOT', $dashboardPrefix.'pending_jobs'), 'Dashboard split across slots');
            check(Codec::compression($dashboard->hget($id, 'payload')) === 'zstd', 'Missing compact payload');
            check($jobs->getJobs([$id])->sole()->status === 'pending', 'Missing pending dashboard record');
        }

        $first = $queue->pop($name);
        check($first->uuid() === $id && $first->attempts() === 1, 'Reservation failed');
        if ($driver === 'horizon-id') {
            check($node->hGetAll($base.':bodies') === $original, 'Missing body was not restored');
            $node->hSet($base.':bodies', $first->member, 'corrupt');
        }
        $first->release(0);
        check($queue->delayedSize($name) === 1, 'Release failed');
        if ($driver === 'horizon-id') {
            check(! isset($watch->timers[$id]) && $metrics->throughputForQueue($name) === 0
                && $metrics->throughputForJob(ClusterProbe::class) === $completed, 'Release changed metrics or retained timer');
        }
        $second = $queue->pop($name);
        check($second->uuid() === $id && $second->attempts() === 2, 'Migration failed');
        if ($driver === 'horizon-id') {
            check($node->hGetAll($base.':bodies') === $original, 'Corrupt body was not restored');
        }
        $runs = ClusterProbe::$runs;
        $second->fire();
        check(ClusterProbe::$runs === $runs + 1 && $queue->size($name) === 0, 'Acknowledgement failed');
        if ($driver === 'horizon-id') {
            check($node->hLen($base.':receipts') === 0 && $node->zCard($base.':receipt-due') === 0,
                'Successful job leaked dashboard receipts');
            check($node->hLen($base.':mirror') === 0, 'Successful job leaked mirror');
            check($jobs->getJobs([$id])->sole()->status === 'completed', 'Missing completion');
            $show = app(JobsController::class)->show($id);
            check($show['payload']->data->command === serialize($probe), 'Dashboard JSON changed');
            $completed++;
            check(! isset($watch->timers[$id]) && $metrics->throughputForQueue($name) === 1
                && $metrics->throughputForJob(ClusterProbe::class) === $completed, 'Incorrect Horizon metrics or timer');
            check(in_array($name, $metrics->measuredQueues(), true)
                && in_array(ClusterProbe::class, $metrics->measuredJobs(), true), 'Missing cluster metric index');

            // Stop after queue acknowledgement to simulate an interrupted dashboard write.
            $lostId = $queue->push($probe, '', $name);
            $lost = $queue->pop($name);
            $store = new Store($redis, $queue->getQueue($name), true);
            check($store->ack($lost->member, $lost->token, DashboardReceipts::header($lost), time() - 1),
                'Receipt was not written atomically with acknowledgement');
            check($node->hLen($base.':receipts') === 1 && $node->zCard($base.':receipt-due') === 1,
                'Missing recovery receipt');
            check($queue->repairDashboard($name) === 1 && $queue->repairDashboard($name) === 0,
                'Receipt recovery was not idempotent');
            check($jobs->getJobs([$lostId])->sole()->status === 'completed' && ClusterProbe::$runs === $runs + 1,
                'Recovery failed or reran a handler');

            $failedId = $queue->push($probe, '', $name);
            $queue->pop($name)->fail(new RuntimeException('Simulated cluster job failure'));
            $failed = $jobs->findFailed($failedId);
            check($node->hLen($base.':receipts') === 0 && $node->zCard($base.':receipt-due') === 0,
                'Failed job leaked dashboard receipts');
            check($failed?->status === 'failed', 'Missing failed job');
            check(! isset($watch->timers[$failedId]) && $metrics->throughputForQueue($name) === 1
                && $metrics->throughputForJob(ClusterProbe::class) === $completed, 'Receipt replay or failure changed metrics');
            check(json_decode($failed->payload, true, flags: JSON_THROW_ON_ERROR)['data']['command'] === serialize($probe),
                'Failed job JSON changed');
        }
        $queue->later(600, $probe, '', $name);
        check($queue->pop($name) === null, 'Delayed job ran early');
        $queue->push($probe, '', $name);
    }

    check($queue->totalSize() === 6, 'Cluster queue discovery missed jobs');
    check($queue->totalDelayedSize() === 3, 'Incorrect cluster-wide delayed count');
    $expected = collect($targets)->pluck(0)->sort()->values()->all();
    $actual = $queue->allPendingJobs()->pluck('queue')->sort()->values()->all();
    check($actual === $expected, 'Cluster queue names changed');
    foreach ($targets as [$name]) {
        check($queue->clear($name) === 2 && $queue->size($name) === 0, 'Cluster clear failed');
    }
    check($other->hget($otherKey.':bodies', 'sentinel') === 'untouched', 'Touched a different application prefix');
    $other->del($otherKey.':bodies');
}

final class ClusterEncryptedProbe implements ShouldBeEncrypted
{
    public static array $delivered = [];

    public function __construct(public string $items) {}

    public function tags(): array
    {
        return ['cluster:encrypted'];
    }

    public function handle(): void
    {
        self::$delivered[] = $this->items;
    }
}

$items = '';
for ($i = 0; $i < 1024; $i++) {
    $items .= "cluster-product-$i\0".($i * 673 % 9989)."\n";
}
$probe = new ClusterEncryptedProbe($items);
app(TagRepository::class)->monitor('cluster:encrypted');
$encryptedCompletions = 0;
foreach (['redis-id', 'horizon-id'] as $driver) {
    $horizon = $driver === 'horizon-id';
    $name = "packed-$driver";
    $options = [
        'driver' => $driver, 'connection' => 'jobs', 'queue' => $name, 'codec' => 'zstd',
        'mirror_bodies' => true, 'dashboard_receipts' => $horizon,
    ];
    foreach ([[false, false, null], [true, false, null], [true, true, null],
        [false, false, 4], [true, false, 4], [true, true, 4],
        [false, false, 5], [true, false, 5], [true, true, 5]] as [$compress, $exclude, $layout]) {
        config(["queue.connections.$name" => $options + [
            'compact_metadata' => $layout === 4,
            'compact_defaults' => $layout === 5,
            'pack_encrypted' => true,
            'lazy_events' => true,
            'lazy_dispatch' => in_array('--inline', $argv, true),
            'compress_encrypted' => $compress,
            'exclude_encrypted' => $exclude ? [ClusterEncryptedProbe::class] : [],
        ]]);
        $writer = (clone app('queue'))->connection($name);
        $id = $writer->push($probe);
        $base = $writer->getQueue($name);
        $member = $redis->lindex($base, 0);
        $frame = $redis->hget($base.':bodies', $member);
        $mode = $exclude ? 1 : 3;
        check(str_starts_with($frame, 'IQ'.chr($layout ?? $mode)), 'Unexpected encrypted frame version');
        if ($layout) {
            check(ord($frame[12]) === ($horizon ? 4 : 0) + $mode, 'Unexpected layout or command mode');
        }
        check(Codec::compression($frame) === ($compress && ! $exclude ? 'zstd' : 'none'), 'Wrong encrypted codec');
        check(! str_contains($frame, 'cluster-product-'), 'Plaintext exposed in Redis');
        check($redis->hget($base.':mirror', $member) === $frame, 'Encrypted mirror differs');
        if ($horizon) {
            check($dashboard->hget($id, 'payload') === $frame, 'Encrypted dashboard frame differs');
        }

        // Simulate a rolling deployment. A reader with packing off restores the mirror.
        config(["queue.connections.$name" => ['codec' => 'none', 'pack_encrypted' => false,
            'compress_encrypted' => false] + $options]);
        $reader = (clone app('queue'))->connection($name);
        $redis->hdel($base.':bodies', $member);
        $job = $reader->pop();
        check($job->uuid() === $id && $redis->hget($base.':bodies', $member) === $frame, 'Mirror restore failed');
        $job->release(0);
        $retry = $reader->pop();
        check($retry->attempts() === 2 && $retry->uuid() === $id, 'Encrypted retry lost identity');
        check(app('encrypter')->decrypt($retry->payload()['data']['command']) === serialize($probe),
            'Laravel could not recover the encrypted job');
        $retry->fire();
        check(ClusterEncryptedProbe::$delivered === [$items] && $reader->size() === 0, 'Encrypted delivery failed');
        ClusterEncryptedProbe::$delivered = [];
        check(! $redis->hlen($base.':mirror'), 'Encrypted mirror not cleared');
        if ($horizon) {
            $show = app(JobsController::class)->show($id);
            $encryptedCompletions++;
            check(is_numeric($dashboard->zscore('monitored_jobs', $id)), 'Missing monitored cluster completion');
            check(! isset($watch->timers[$id]) && $metrics->throughputForQueue($name) === $encryptedCompletions
                && $metrics->throughputForJob(ClusterEncryptedProbe::class) === $encryptedCompletions,
                'Monitored encrypted job metrics missing or duplicated');
            check($show['status'] === 'completed' &&
                app('encrypter')->decrypt($show['payload']->data->command) === serialize($probe),
                'Horizon did not recover encrypted job details');
            check(! $redis->hlen($base.':receipts') && ! $redis->zcard($base.':receipt-due'), 'Receipt leak');
        }
    }
}

// A window never decides which member to take. Each queue still uses
// the existing hash slot and can recover an encrypted body from its mirror.
config(['queue.connections.window' => [
    'driver' => 'horizon-id', 'connection' => 'jobs', 'queue' => 'window',
    'mirror_bodies' => true, 'compress_encrypted' => true, 'pack_encrypted' => true,
    'migration_window' => true, 'migration_batch_size' => 2,
    'lazy_migrations' => in_array('--inline', $argv, true),
]]);
$window = app('queue')->connection('window');
foreach ($targets as [$name]) {
    $ids = [];
    for ($i = 0; $i < 4; $i++) {
        $ids[$window->later(0, $probe, '', $name)] = true;
    }
    $key = $window->getQueue($name);
    for ($i = 0; $i < 4; $i++) {
        if ($i === 2) {
            $redis->hdel($key.':bodies', $redis->lindex($key, 0));
        }
        $job = $window->pop($name);
        check($job && isset($ids[$job->getJobId()]) && $job->attempts() === 1, 'Window reservation mismatch');
        unset($ids[$job->getJobId()]);
        $job->fire();
        check($job->acknowledged && ! isset($watch->timers[$job->getJobId()]), 'Window completion missing');
    }
    check(! $ids && ! $window->size($name) && ! $redis->hlen($key.':mirror'), 'Window leaked cluster entries');
}

echo "Redis Cluster ($client), three primaries, $checks checks passed".PHP_EOL;

require __DIR__."/batches.php";
checkMigrationChunks($redis);
