<?php

// Simulate successive deploys with fresh QueueManagers and one unchanged connection name.
use IdQueue\Compatibility\Framework;
use IdQueue\Job;
use IdQueue\ServiceProvider;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Queue\Console\RetryCommand;
use Illuminate\Queue\RedisQueue;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Redis\Connections\PhpRedisClusterConnection;
use Illuminate\Redis\Connections\PredisClusterConnection;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Jobs\RetryFailedJob;
use Laravel\Horizon\RedisQueue as HorizonQueue;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
    $GLOBALS['checks']++;
}

function rejects(callable $action, string $message): void
{
    try {
        $action();
    } catch (LogicException) {
        check(true, $message);
        return;
    }
    throw new RuntimeException($message);
}

$checks = 0;
check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass the Horizon checkout');
check(getenv('REDIS_PORT') === '16382', 'Use the dedicated loopback Redis on port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
class MigrationProbe
{
    public static array $handled = [];

    public function __construct(public string $value)
    {
    }

    public function handle(): void
    {
        self::$handled[] = $this->value;
    }
}

class EncryptedMigrationProbe extends MigrationProbe implements ShouldBeEncrypted
{
}

$prefix = 'migration_'.bin2hex(random_bytes(8));
foreach ([
    'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "$prefix:queue:",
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
$cluster = in_array('--cluster', $argv, true);
if ($cluster) {
    $seeds = array_map(fn ($port) => ['host' => '127.0.0.1', 'port' => $port], [17400, 17401, 17402]);
    config([
        'database.redis' => [
            'client' => config('database.redis.client'),
            'options' => ['cluster' => 'redis', 'prefix' => "$prefix:queue:"],
            'clusters' => ['default' => $seeds],
        ],
        'horizon.use' => 'default',
    ]);
    \Laravel\Horizon\Horizon::use('default');
    $app->forgetInstance('redis');
}
config(['id-queue.dashboard' => true]);
$app->register(\IdQueue\ServiceProvider::class);
$redis = app('redis')->connection();
$dashboard = app('redis')->connection('horizon');
$jobs = app(JobRepository::class);
check(Framework::isCluster($redis) === $cluster && Framework::isCluster($dashboard) === $cluster, 'Wrong Redis transport');
$client = config('database.redis.client');
if (! method_exists(Connection::class, 'hasHashTag')) {
    // Laravel 12 lacks cluster-aware queue keys and Horizon may select the first seed.
    $clusterClass = $client === 'phpredis' ? PhpRedisClusterConnection::class : PredisClusterConnection::class;
    $unsupported = new $clusterClass($redis->client());
    rejects(fn () => ServiceProvider::validateTransport($unsupported), 'Unsupported cluster connection accepted');
    $horizonName = config('horizon.use');
    config(['horizon.use' => 'legacy_cluster', 'database.redis.clusters.legacy_cluster' => [['host' => '127.0.0.1']]]);
    rejects(fn () => ServiceProvider::validateTransport($dashboard, true), 'Cluster fallback to first seed accepted');
    config(['horizon.use' => $horizonName, 'database.redis.clusters.legacy_cluster' => null]);
}

foreach (['redis-id', 'horizon-id'] as $driver) {
    MigrationProbe::$handled = [];
    $horizon = $driver === 'horizon-id';
    $name = "existing-$driver";
    $queue = "orders-$driver";
    $jsonKey = $cluster ? "queues:{".$queue."}" : "queues:$queue";
    $base = ['driver' => $driver, 'queue' => $queue, 'connection' => 'default', 'retry_after' => 90, 'block_for' => null];
    $deploy = static function (string $mode, array $overrides = []) use ($name, $base) {
        config(["queue.connections.$name" => $overrides + ['migration' => $mode] + $base]);
        $manager = clone app('queue');

        return [$manager, $manager->connection($name)];
    };
    rejects(fn () => $deploy('typo'), 'Unknown migration mode accepted');
    rejects(fn () => $deploy('id', ['block_for' => 1]), 'Blocking dual reader accepted');
    rejects(fn () => $deploy('legacy', ['block_for' => 0]), 'Indefinite dual blocking accepted');
    rejects(fn () => $deploy('off', ['block_for' => 5, 'notify' => false]), 'Blocking without wake-ups accepted');
    rejects(fn () => $deploy('off', ['notify' => 'false']), 'Accepted non-boolean notify setting');

    // Original producers and old workers know nothing about ID storage.
    config(["queue.connections.$name" => ['driver' => 'redis'] + $base]);
    $stockClass = $horizon ? HorizonQueue::class : RedisQueue::class;
    $stock = new $stockClass(app('redis'), $queue, 'default', 90);
    $stock->setConnectionName($name)->setContainer($app);
    $stock->setConfig(config("queue.connections.$name"));
    Carbon::setTestNow($now = Carbon::now());
    $stock->push(new MigrationProbe('in-flight'));
    $inFlight = $stock->pop();
    $stock->push(new EncryptedMigrationProbe('encrypted'));
    $raw = $redis->lindex($jsonKey, 0);
    check(! str_starts_with(json_decode($raw, true, flags: JSON_THROW_ON_ERROR)['data']['command'], 'O:'), 'Expected encrypted stock command');
    $stock->later(50, new MigrationProbe('delayed'));
    $stock->push(new MigrationProbe('release'));

    // Readers deploy first. Writes must still work for unaware stock workers.
    $originalManager = app('queue');
    [$legacyManager, $legacy] = $deploy('legacy', ['notify' => false]);
    $key = $legacy->getQueue(null);
    $state = $legacy->diagnostics();
    check($state['legacy'] === ['ready' => 2, 'delayed' => 1, 'reserved' => 1]
        && array_sum($state['id']) === 0 && $state['quarantine'] === 0 && $state['receipts'] === 0, 'Unsafe drain signal');
    $cli = new \IdQueue\Console\CheckQueue;
    $cli->setLaravel($app);
    $tester = new \Symfony\Component\Console\Tester\CommandTester($cli);
    $app->instance('queue', $legacyManager);
    try {
        check($tester->execute(['connection' => $name, '--require-empty' => 'legacy']) === 1, 'Busy JSON queue passed');
        check($tester->execute(['connection' => $name, '--require-empty' => 'id']) === 0, 'Empty ID queue failed');
        check(json_decode($tester->getDisplay(), true)['legacy']['delayed'] === 1, 'Missing delayed count');
    } finally {
        $app->instance('queue', $originalManager);
    }
    check($legacy->size() === 4 && $legacy->pendingSize() === 2 && $legacy->reservedSize() === 1 &&
        $legacy->delayedSize() === 1, 'Incomplete pre-existing backlog');
    check($legacy->totalSize() === 4 && $legacy->totalPendingSize() === 2 &&
        $legacy->totalDelayedSize() === 1 && $legacy->totalReservedSize() === 1, 'JSON-only queue not discovered');
    check($legacy->migrationCounts($queue) === [
        'legacy' => ['ready' => 2, 'delayed' => 1, 'reserved' => 1],
        'id' => ['ready' => 0, 'delayed' => 0, 'reserved' => 0],
    ], 'Unexpected migration counts for stock backlog');
    check($legacy->pendingJobs()->count() === 2 && $legacy->delayedJobs()->count() === 1 &&
        $legacy->reservedJobs()->count() === 1, 'Incomplete JSON inspections');
    $job = $legacy->pop();
    check(! ($job instanceof Job) && $job->getRawBody() === $raw, 'Original Redis payload changed in transit');
    check($job->getConnectionName() === $name && $job->getQueue() === $queue, 'Legacy connection or queue changed');
    $job->fire();
    $job = $legacy->pop();
    $releasedId = $job->getJobId();
    $job->release(10);
    check($stock->delayedSize() === 2 && $legacy->delayedSize() === 2, 'Release moved JSON to wrong backend');
    $legacy->push(new MigrationProbe('old-worker'));
    check((int) $redis->llen("$jsonKey:notify") === 1, 'Polling option suppressed a legacy wake-up');
    check($stock->pendingSize() === 1 && ! $redis->hlen("$key:bodies"), 'Legacy producer wrote ID payloads');
    $stock->pop()->fire();
    $legacy->bulk([new MigrationProbe('batch-a'), new MigrationProbe('batch-b')]);
    check($stock->pendingSize() === 2, 'Legacy bulk was not JSON');

    // Switch only the write target. Existing JSON and new ID jobs must both progress.
    [, $id] = $deploy('id', ['notify' => false]);
    $id->push(new MigrationProbe('id-a'));
    $id->push(new MigrationProbe('id-b'));
    check(! $redis->exists("$key:notify") && (int) $redis->llen("$jsonKey:notify") === 2,
        'ID queue changed legacy wake-up policy');
    check($redis->hlen("$key:bodies") === 2 && $stock->pendingSize() === 2, 'Wrong backend after switchover');
    check($id->size() === 7 && $id->pendingSize() === 4 && $id->readyNow() === 4, 'Mixed counts do not include both formats');
    check($id->pendingJobs()->count() === 4 && $id->totalSize() === 7, 'Mixed inspections or aggregate count failed');
    check($id->migrationCounts() === [
        'legacy' => ['ready' => 2, 'delayed' => 2, 'reserved' => 1],
        'id' => ['ready' => 2, 'delayed' => 0, 'reserved' => 0],
    ], 'Mixed migration counts lost a namespace');
    rejects(fn () => $id->clear(), 'Clear during migration should require explicit backend selection');
    $sources = [];
    for ($i = 0; $i < 4; $i++) {
        $job = $id->pop();
        $sources[] = $job instanceof Job;
        if ($horizon) {
            $wire = $dashboard->hget($job->getJobId(), 'payload');
            check($job instanceof Job ? str_starts_with($wire, 'IQ') : json_validate($wire), 'Mismatched dashboard format on reserve');
        }
        $job->fire();
    }
    check($sources[0] !== $sources[1] && $sources[2] !== $sources[3], 'Starved one payload format');
    check($id->pop() === null, 'Early release or duplicate delivery');
    Carbon::setTestNow($now->copy()->addSeconds(11));
    $job = $id->pop();
    check($job->getJobId() === $releasedId && $job->attempts() === 2, 'JSON release lost identity or attempt');
    $job->fire();
    Carbon::setTestNow($now->copy()->addSeconds(51));
    $job = $id->pop();
    check($job->attempts() === 1 && ! ($job instanceof Job), 'Legacy delayed payload failed migration');
    $job->fire();
    Carbon::setTestNow($now->copy()->addSeconds(91));
    $job = $id->pop();
    check($job->getJobId() === $inFlight->getJobId() && $job->attempts() === 2, 'Expired stock reservation did not recover');
    $job->fire();
    check($id->size() === 0 && $stock->size() === 0, 'Stock backlog did not drain');

    // Preserve explicitly named queues during a rolling deploy, including manual cluster tags.
    $other = $cluster ? '{secondary}' : 'tenant:secondary';
    $stock->push(new MigrationProbe('secondary-json'), '', $other);
    $id->push(new MigrationProbe('secondary-id'), '', $other);
    check($id->size() === 0 && $id->size($other) === 2, 'Named jobs leaked to default queue');
    check($id->totalSize() === 2 && $id->allPendingJobs()->count() === 2, 'Named queue discovery double-counted jobs');
    $id->pop($other)->fire();
    $id->pop($other)->fire();
    check($id->size($other) === 0, 'Named queue not drained');

    // A JSON job fails under the new worker. Retry onto ID storage using the real Horizon retry handler.
    $stock->push(new MigrationProbe('json-retry'));
    $job = $id->pop();
    $failedId = $job->getJobId();
    $body = $job->getRawBody();
    $job->fail(new RuntimeException('intentional legacy failure'));
    [$manager, $id] = $deploy('id');
    if ($horizon) {
        check(json_validate($dashboard->hget($failedId, 'payload')), 'Failed stock payload must remain JSON');
        (new RetryFailedJob($failedId))->handle($manager, $jobs);
    } else {
        $id->pushRaw($body);
    }
    $retry = $id->pop();
    check($retry instanceof Job && $retry->attempts() === 1, 'Legacy retry did not switch to ID storage');
    if ($horizon) {
        check($retry->payload()['retry_of'] === $failedId, 'Lost legacy retry relationship');
    }
    $retry->fire();

    // Roll back writes with an ID reservation, delayed job and failure still outstanding.
    $id->push(new MigrationProbe('id-retry'));
    $job = $id->pop();
    $failedId = $job->getJobId();
    $body = $job->getRawBody();
    $job->fail(new RuntimeException('intentional ID failure'));
    $id->later(10, new MigrationProbe('id-delayed'));
    $id->push(new MigrationProbe('id-in-flight'));
    $held = $id->pop();
    [$manager, $rollback] = $deploy('legacy');
    if ($horizon) {
        (new RetryFailedJob($failedId))->handle($manager, $jobs);
    } else {
        $rollback->pushRaw($body);
    }
    check($stock->pendingSize() === 1 && $rollback->size() === 3, 'Reverse retry did not use JSON');
    check($rollback->migrationCounts() === [
        'legacy' => ['ready' => 1, 'delayed' => 0, 'reserved' => 0],
        'id' => ['ready' => 0, 'delayed' => 1, 'reserved' => 1],
    ], 'Unexpected migration counts during rollback');
    $retry = $stock->pop();
    check($retry->attempts() === 1 && ! ($retry instanceof Job), 'Rolled-back retry cannot run on stock worker');
    $retry->fire();
    $held->release(0);
    $job = $rollback->pop();
    check($job instanceof Job && $job->attempts() === 2, 'Rollback lost released ID reservation');
    $job->fire();
    Carbon::setTestNow($now->copy()->addSeconds(102));
    $rollback->pop()->fire();
    check($rollback->size() === 0 && $rollback->pop() === null && $stock->size() === 0, 'Backlog after rollback');

    // ID-only workers must leave new JSON jobs untouched when the flag is off.
    $stock->push(new MigrationProbe('untouched'));
    [, $off] = $deploy('off');
    rejects(fn () => $off->migrationCounts(), 'Off mode inspected legacy queue');
    check($off->pop() === null && $off->size() === 0 && $stock->size() === 1, 'Off mode touched JSON queue');
    $stock->pop()->fire();
    // Laravel queue:retry preserves the failed job's UUID, unlike Horizon's retry handler.
    [$manager, $retryQueue] = $deploy('id', ['dashboard_receipts' => $horizon]);
    $stock->push(new MigrationProbe('same-uuid'));
    $failed = $retryQueue->pop();
    $failedId = $failed->getJobId();
    $failed->fail(new RuntimeException('legacy job to retry with same UUID'));
    $command = new class extends RetryCommand {
        public function retry(object $job): void
        {
            $this->retryJob($job);
        }
    };
    $command->setLaravel($app);
    $original = app('queue');
    $app->instance('queue', $manager);
    try {
        $command->retry((object) ['payload' => $failed->getRawBody(), 'connection' => $name, 'queue' => $queue]);
    } finally {
        $app->instance('queue', $original);
    }
    $job = $retryQueue->pop();
    check($job instanceof Job && $job->uuid() === $failed->uuid() && $job->attempts() === 1, 'Laravel retry changed UUID or attempts');
    $job->fire();
    if ($horizon) {
        check($jobs->getJobs([$failedId])->sole()->status === 'completed', 'Laravel retry left old failed status');
        check(! is_numeric($dashboard->zscore('failed_jobs', $failedId)), 'Laravel retry left stale failure index');
    }
    Carbon::setTestNow();

    $expected = ['in-flight', 'encrypted', 'delayed', 'release', 'old-worker', 'batch-a', 'batch-b',
        'id-a', 'id-b', 'json-retry', 'id-retry', 'id-in-flight', 'id-delayed', 'untouched', 'same-uuid', 'secondary-json', 'secondary-id'];
    sort($expected);
    sort(MigrationProbe::$handled);
    check(MigrationProbe::$handled === $expected, 'Duplicate or missing job during migration');
    echo "PASS $client $driver migration\n";
}

echo "PASS $checks migration checks\n";
