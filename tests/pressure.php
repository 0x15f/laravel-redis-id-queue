<?php

declare(strict_types=1);

use IdQueue\DashboardRepository;
use IdQueue\ServiceProvider;
use IdQueue\Store;
use Illuminate\Redis\RedisManager;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Events\JobPending;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

class PressureProbe
{
    public static int $runs = 0;

    public function handle(): void
    {
        self::$runs++;
    }
}

check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php') && chdir($argv[1]), 'Pass the Horizon checkout');
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
$client = getenv('REDIS_CLIENT');
check(getenv('REDIS_PORT') === '16845' && in_array($client, ['phpredis', 'predis'], true), 'Run scripts/pressure.sh');
$prefix = 'pressure_'.bin2hex(random_bytes(8));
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
    $cfg = config("database.redis.$name");
    check($cfg['host'] === '127.0.0.1' && (int) $cfg['port'] === 16845 && empty($cfg['url']), 'Unsafe Redis target');
}
check(config('database.redis.client') === $client && config('database.redis.options.prefix') === "$prefix:queue:" &&
    config('database.redis.horizon.options.prefix') === "$prefix:horizon:", 'Unexpected Redis config');
config(['id-queue.dashboard' => true, 'id-queue.inline_push' => true, 'id-queue.inline_ack' => true]);
$app->register(\IdQueue\ServiceProvider::class);
$admin = new Redis;
$admin->connect('127.0.0.1', 16845, 2);
$run = getenv('IDQ_TEST_NODE');
check($run && $run === $admin->info('server')['run_id'], 'Refusing to alter an unrelated Redis server');
check($admin->config('GET', 'maxmemory-policy')['maxmemory-policy'] === 'noeviction', 'Expected noeviction');
$capacity = $admin->config('GET', 'maxmemory')['maxmemory'];
check((int) $capacity === 64 * 1024 * 1024, 'Unexpected memory limit');
$redis = app('redis')->connection();
$dashboard = app('redis')->connection('horizon');

function rejectUnderPressure(Redis $admin, callable $action): void
{
    $limit = $admin->config('GET', 'maxmemory')['maxmemory'];
    check((bool) $admin->config('SET', 'maxmemory', '1'), 'Cannot set memory limit');
    try {
        $action();
    } catch (Throwable $e) {
        check(str_contains($e->getMessage(), 'OOM'), 'Unexpected error: '.$e);
        return;
    } finally {
        check((bool) $admin->config('SET', 'maxmemory', $limit), 'Cannot restore memory limit');
    }
    throw new LogicException('Write appeared successful despite Redis being over capacity');
}

// Reject the first proof write and then a push with the proof already in Redis.
// Delete rather than fire these test reservations to keep handler counts independent.
config(['queue.connections.inline' => ['driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'inline']]);
$inline = app('queue')->connection('inline');
$key = $inline->getQueue(null);
$drain = static function (string $id, bool $delayed = false) use ($inline, $redis, $dashboard, $key): void {
    $member = $delayed ? $redis->zrange("$key:delayed", 0, 0)[0] : $redis->lindex($key, 0);
    check($redis->llen($key) === (int) ! $delayed && $redis->zcard("$key:delayed") === (int) $delayed
        && $redis->hlen("$key:bodies") === 1 && $redis->llen("$key:notify") === (int) ! $delayed
        && $dashboard->hget($id, 'status') === 'pending'
        && $dashboard->hget($id, 'payload') === $redis->hget("$key:bodies", $member), 'Missing or duplicate publication');
    $job = $inline->pop();
    check($job->getJobId() === $id && $job->attempts() === 1, 'Unexpected reservation after fallback');
    $job->delete();
    check($job->acknowledged && ! $inline->size() && ! $dashboard->zcard('pending_jobs'), 'Inline job did not drain');
};
foreach (['cold', 'warm'] as $phase) {
    $recent = $dashboard->zcard('recent_jobs');
    rejectUnderPressure($admin, fn () => $inline->push(new PressureProbe));
    rejectUnderPressure($admin, fn () => $inline->later(10, new PressureProbe));
    check(! $inline->size() && ! $redis->hlen("$key:bodies") && ! $redis->hlen("$key:attempts")
        && ! $redis->llen("$key:notify") && ! $dashboard->zcard('pending_jobs')
        && $dashboard->zcard('recent_jobs') === $recent, "Rejected $phase push left a partial write");
    if ($phase === 'cold') {
        // Use a fresh client rather than waiting out the failed proof's backoff.
        app('redis')->purge('horizon');
        $dashboard = app('redis')->connection('horizon');
    }
    $drain($inline->push(new PressureProbe));
    $drain($inline->later(0, new PressureProbe), true);
    check(count($admin->keys("$prefix:horizon:idq:inline:*")) === 1, 'Expected one live marker after recovery');
}
echo "PASS $client inline push under cold and warm memory pressure\n";

$metrics = app(MetricsRepository::class);
$before = $metrics->throughputForQueue('inline');
$id = $inline->push(new PressureProbe);
$job = $inline->pop();
rejectUnderPressure($admin, fn () => $job->delete());
check($metrics->throughputForQueue('inline') === $before, 'Rejected metric sample changed throughput');
if ($job->acknowledged) {
    // Redis can allow the script's initial removals and the rest of its
    // writes, then reject the independent metrics script under noeviction.
    $job->delete();
    check(! $inline->size() && ! $redis->hexists("$key:bodies", $job->member)
        && $dashboard->hget($id, 'status') === 'completed' && $metrics->throughputForQueue('inline') === $before,
        'Replayed completion after a separate metric error');
    echo "PASS $client acknowledged job survived a rejected metrics write\n";
} else {
    check($redis->hget("$key:leases", $job->member) === $job->token
        && $redis->hexists("$key:bodies", $job->member) && $dashboard->hget($id, 'status') === 'reserved',
        'Rejected inline ACK changed the live lease');
    $job->delete();
    check($job->acknowledged && $inline->size() === 0 && $dashboard->hget($id, 'status') === 'completed'
        && $metrics->throughputForQueue('inline') === $before + 1, 'ACK failed after restoring capacity');
    echo "PASS $client inline ACK rejected before lease removal and recovered\n";
}

// Both writes are legal separately. Exercise a denied proof SET and then
// selectors that reject the combined EVAL key list before the script runs.
$jobs = app(JobRepository::class);
$writes = '+eval +evalsha +hexists +hset +hsetnx +zadd +zcard +expireat +llen +rpush +exists';
$policies = [
    'proof' => ["~$prefix:*", ...explode(' ', $writes)],
    'combined' => ["($writes +set ~$prefix:horizon:*)", "($writes ~$prefix:queue:*)"],
];
foreach ([['proof', false], ['combined', false], ['proof', true], ['combined', true]] as [$case, $delayed]) {
    $rules = $policies[$case];
    $user = 'inline-'.bin2hex(random_bytes(8));
    $password = bin2hex(random_bytes(32));
    check((bool) $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password,
        '+ping', '+select', ...$rules), 'Cannot create temporary inline user');
    try {
        $server = ['host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password];
        $manager = new RedisManager($app, $client, [
            'default' => ['prefix' => "$prefix:queue:"] + $server,
            'horizon' => ['prefix' => "$prefix:horizon:"] + $server,
        ]);
        $app->instance(JobRepository::class, new DashboardRepository($manager));
        $restricted = new \IdQueue\IdQueue($manager, 'inline', 'default');
        $restricted->setContainer($app);
        $restricted->setConnectionName('inline')->setConfig($inline->getConfig());
        $restricted->enableInlinePush();
        $denials = static function () use ($admin): int {
            preg_match('/^errorstat_NOPERM:count=(\d+)/m', $admin->rawCommand('INFO', 'errorstats'), $matches);

            return (int) ($matches[1] ?? 0);
        };
        $before = $denials();
        $id = $delayed ? $restricted->later(0, new PressureProbe) : $restricted->push(new PressureProbe);
        check($denials() > $before, "Expected a rejected $case request");
    } finally {
        $app->instance(JobRepository::class, $jobs);
        $admin->rawCommand('ACL', 'DELUSER', $user);
    }
    $drain($id, $delayed);
}
config(['id-queue.inline_push' => false]);
echo "PASS $client inline push permissions and one-time fallback\n";

// Selectors allow the same ACK and history commands separately. Redis must
// reject the mixed key list before either write, then authorize each half.
$user = 'ack-'.bin2hex(random_bytes(8));
$password = bin2hex(random_bytes(32));
$commands = '+eval +evalsha +hget +hlen +zrem +hdel +hmget +hexists +zadd +hset +expireat +exists';
check((bool) $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password, '+ping', '+select',
    "($commands +set ~$prefix:horizon:*)", "($commands ~$prefix:queue:*)"), 'Cannot create temporary ACK user');
$tags = app(TagRepository::class);
try {
    $id = $inline->push(new PressureProbe);
    $job = $inline->pop();
    $server = ['host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password];
    $manager = new RedisManager($app, $client, [
        'default' => ['prefix' => "$prefix:queue:"] + $server,
        'horizon' => ['prefix' => "$prefix:horizon:"] + $server,
    ]);
    $app->instance(JobRepository::class, new DashboardRepository($manager));
    $app->instance(TagRepository::class, new \IdQueue\HorizonTags($manager));
    $restricted = new \IdQueue\IdQueue($manager, 'inline', 'default');
    $restricted->setContainer($app);
    $restricted->setConnectionName('inline')->setConfig($inline->getConfig());
    $restricted->enableInlineAck([$app->getBindings()[\Laravel\Horizon\Listeners\MarkJobAsComplete::class]['concrete'], null]);
    $count = $metrics->throughputForQueue('inline');
    $before = $denials();
    $restricted->deleteReserved('inline', $job);
    check($denials() > $before && $job->acknowledged && $inline->size() === 0
        && $dashboard->hget($id, 'status') === 'completed' && $metrics->throughputForQueue('inline') === $count + 1,
        'Denied combined command did not fall back to one ACK and one completion');
} finally {
    $app->instance(JobRepository::class, $jobs);
    $app->instance(TagRepository::class, $tags);
    $admin->rawCommand('ACL', 'DELUSER', $user);
}
echo "PASS $client inline ACK with disjoint Redis permissions\n";

$base = 'idq:{pressure}';
$store = new Store($redis, $base, true);
$body = (new IdQueue\Codec)->encode(['catalog' => str_repeat("shirt\0", 12000)]);
// The first reservation needs to allocate a counter in sparse mode.
$sparse = new Store($redis, $base, false, true);
$sparse->push('fresh', $body, 0, null);
rejectUnderPressure($admin, fn () => $sparse->poll('rejected', 90, 0, 10, true));
check(! $redis->exists("$base:attempts") && $sparse->counts() === [1, 0, 0]
    && $sparse->inspect('pending') === [[$body, 0]], 'Rejected first reservation mutated the sparse job');
check($sparse->reserve('recovered', 90) === ['fresh', $body, 0] && $sparse->ack('fresh', 'recovered'),
    'Sparse job failed after restoring capacity');

// Saturation must not trigger a second insertion with the inline body.
$source = \IdQueue\PendingFrame::key($dashboard, 'copy-source');
check(is_string($source), 'Expected a reusable Horizon key');
$dashboard->hset('copy-source', 'payload', $body);
rejectUnderPressure($admin, fn () => $store->push('copy', $body, 0, null, $source));
check($store->counts() === [0, 0, 0] && ! $redis->hexists("$base:bodies", 'copy'), 'Rejected copy left a job');
$store->push('copy', $body, 0, null, $source);
$dashboard->del('copy-source');
check($store->reserve('recovered', 90) === ['copy', $body, 0], 'Copy depended on dashboard lifetime');
check($store->ack('copy', 'recovered'), 'Copied job not acknowledged');

$store->push('a', $body, 0, null);

rejectUnderPressure($admin, fn () => $store->reserve('failed', 90));
check($store->counts() === [1, 0, 0] && $redis->lindex($base, 0) === 'a' && $redis->llen("$base:notify") === 1,
    'Rejected reservation lost a ready job');
check($store->reserve('lease', 90) === ['a', $body, 0], 'Rejected reservation consumed an attempt');
$attempts = [
    fn () => $store->ack('a', 'lease', "completion\n", 120),
    fn () => $store->release('a', 'lease', 120),
    fn () => $store->defer('a', 'lease', 120),
    fn () => $store->quarantine('a', 'lease'),
    fn () => $store->migrate(100, 1),
];
foreach ($attempts as $action) {
    rejectUnderPressure($admin, $action);
    check($store->counts() === [0, 0, 1] && $redis->hget("$base:leases", 'a') === 'lease'
        && $store->inspect('reserved') === [[$body, 1]] && $redis->hget("$base:mirror", 'a') === $body,
        'Failed transition changed the reservation');
    foreach (['receipts', 'receipt-due', 'quarantine', 'notify'] as $suffix) {
        check(! $redis->exists("$base:$suffix"), "Incomplete transition created $suffix");
    }
}
check($store->migrate(100, 1) === [[$body, 1]], 'Expired lease did not migrate after recovery');
check($store->reserve('new', 200) === ['a', $body, 1], 'Recovered item is missing');
check(! $store->ack('a', 'lease') && $store->ack('a', 'new'), 'Old worker could delete or current worker could not delete');
check($store->counts() === [0, 0, 0], 'Stuck reservation');
echo "PASS $client rejected ID transitions and lease recovery\n";

if ($client === 'predis') {
    // Stock RedisQueue ignores an ErrorInterface returned from EVAL.
    $unsafe = new RedisManager($app, $client, ['default' => [
        'host' => '127.0.0.1', 'port' => 16845, 'options' => ['exceptions' => false],
    ]]);
    try {
        ServiceProvider::validateTransport($unsafe->connection());
        throw new LogicException('Accepted silent Predis errors during JSON rollout');
    } catch (InvalidArgumentException $e) {
        check(str_contains(strtolower($e->getMessage()), 'exception'), 'Unexpected Predis rejection');
    }
}

foreach (['redis-id', 'horizon-id'] as $driver) {
    foreach (['legacy', 'id'] as $mode) {
        $name = "$driver-$mode";
        config(["queue.connections.$name" => [
            'driver' => $driver, 'migration' => $mode, 'connection' => 'default', 'queue' => $name,
            'mirror_bodies' => true, 'dashboard_receipts' => $driver === 'horizon-id',
        ]]);
        $q = app('queue')->connection($name);
        rejectUnderPressure($admin, fn () => $q->push(new PressureProbe));
        rejectUnderPressure($admin, fn () => $q->later(30, new PressureProbe));
        check($q->size() === 0, 'Rejected write left a queued job');
        $key = $q->getQueue(null);
        foreach (['attempts', 'bodies', 'mirror', 'notify'] as $suffix) {
            check(! $redis->exists("$key:$suffix"), "Rejected write leaked $suffix");
        }
        $id = $q->push(new PressureProbe);
        $reserved = $q->pop();
        check($reserved->getJobId() === $id, 'Recovered job missing');
        $reserved->fire();
        check($q->size() === 0, 'Queue did not drain');
        echo "PASS $client $driver $mode pressure rejection and restart\n";
    }
}

// Reject the actual Horizon write immediately after the queue script commits.
// Run in a private process and restore the prior event listeners after the fault.
function interruptDashboard(string $type, callable $action, Redis $admin): void
{
    $bus = app('events');
    $listeners = $bus->getListeners($type);
    check(count($listeners) > 0, 'No Horizon listeners registered');
    $bus->forget($type);
    $bus->listen($type, function ($event) use ($admin, $listeners, $type) {
        rejectUnderPressure($admin, fn () => $listeners[0]($type, [$event]));
        throw new RuntimeException('Injected dashboard write failure');
    });
    try {
        $action();
        throw new LogicException('Horizon error went unreported');
    } catch (RuntimeException $e) {
        check($e->getMessage() === 'Injected dashboard write failure', $e->getMessage());
    } finally {
        $bus->forget($type);
        foreach ($listeners as $listener) {
            $bus->listen($type, fn ($event) => $listener($type, [$event]));
        }
    }
}

$q = app('queue')->connection('horizon-id-id');
$jobs = app(JobRepository::class);
interruptDashboard(JobPending::class, fn () => $q->push(new PressureProbe), $admin);
check($q->size() === 1, 'An accepted enqueue was lost after a dashboard failure');
$job = $q->pop();
$id = $job->getJobId();
check($jobs->getJobs([$id])->sole()->status === 'reserved', 'Missing Horizon record after recovery');
interruptDashboard(JobDeleted::class, fn () => $job->fire(), $admin);
check($q->size() === 0 && $q->diagnostics()['receipts'] === 1, 'Lost acknowledgement or receipt');
Carbon::setTestNow(Carbon::now()->addSeconds(61));
check($q->repairDashboard() === 1 && $q->repairDashboard() === 0, 'Failed receipt replay');
check($jobs->getJobs([$id])->sole()->status === 'completed', 'Unrepaired completion');
check(PressureProbe::$runs === 5, 'Dashboard replay changed execution count');
echo "PASS $client committed work survived Horizon pressure and receipt replay\n";

// Stock JSON jobs keep Laravel's release / delete semantics. An OOM reported by
// Horizon may arrive after a successful queue transition. Verify membership.
foreach (['redis-id-legacy', 'horizon-id-legacy'] as $name) {
    $q = app('queue')->connection($name);
    foreach (['reserve', 'release', 'ack', 'migrate'] as $op) {
        $id = $q->push(new PressureProbe);
        $job = $op === 'reserve' ? null : $q->pop();
        if ($op === 'migrate') {
            $job->release(0);
        }
        try {
            check((bool) $admin->config('SET', 'maxmemory', '1'), 'Cannot set memory limit');
            match ($op) {
                'reserve', 'migrate' => $q->pop(),
                'release' => $job->release(0),
                'ack' => $job->delete(),
            };
        } catch (Throwable $error) {
            check(str_contains($error->getMessage(), 'OOM'), 'Unexpected legacy failure: '.$error);
        } finally {
            check((bool) $admin->config('SET', 'maxmemory', $capacity), 'Cannot restore memory limit');
        }
        check($q->size() === ($op === 'ack' ? 0 : 1), "Lost or duplicated stock job during $op");
        if ($op !== 'ack') {
            Carbon::setTestNow(Carbon::now()->addSeconds(95));
            try {
                $remaining = $q->pop();
                check($remaining && $remaining->getJobId() === $id, "Failed recovery after $op");
                $remaining->delete();
                check($q->size() === 0, 'Unexpected backlog');
            } finally {
                Carbon::setTestNow();
            }
        }
    }
    echo "PASS $client $name stock queue membership under pressure\n";
}

// Let the mirrored backlog cross a real memory ceiling without injecting errors.
$frame = (new IdQueue\Codec('none'))->encode(['data' => str_repeat('x', 65536)]);
$limit = (int) $admin->info('memory')['used_memory'] + 2 * 1024 * 1024;
$accepted = [];
try {
    check((bool) $admin->config('SET', 'maxmemory', (string) $limit), 'Cannot set test ceiling');
    for ($i = 0; $i < 100; $i++) {
        $id = "bulk-$i";
        try {
            $store->push($id, $frame, 0, null);
            $accepted[] = $id;
        } catch (Throwable $error) {
            check(str_contains($error->getMessage(), 'OOM'), 'Unexpected rejection: '.$error);
            break;
        }
    }
} finally {
    check((bool) $admin->config('SET', 'maxmemory', $capacity), 'Cannot restore memory limit');
}
$n = count($accepted);
check($n > 0 && $n < 100 && $store->counts() === [$n, 0, 0], 'Expected a partially admitted batch');
foreach (['bodies', 'attempts', 'mirror'] as $suffix) {
    check($redis->hlen("$base:$suffix") === $n, "Incomplete or orphaned $suffix");
}
foreach ($accepted as $id) {
    check($store->reserve('drain', 300) === [$id, $frame, 0] && $store->ack($id, 'drain'), 'Partial batch diverged');
}
check($store->counts() === [0, 0, 0] && ! $redis->exists("$base:notify"), 'Backlog did not drain');
check($admin->info('stats')['evicted_keys'] === 0, 'Unexpected eviction');
echo "PASS $client drained all $n accepted jobs after saturation, no evictions\n";
