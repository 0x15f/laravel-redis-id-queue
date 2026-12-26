<?php

// Invoke via scripts/failover.sh. Refuse any server outside the disposable cluster.
use IdQueue\ClusterRecovery;
use IdQueue\Codec;
use IdQueue\DashboardReceipts;
use IdQueue\Store;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Horizon;

use function Orchestra\Testbench\container;

class PromotionProbe
{
    public static array $runs = [];
    public string $body;

    public function __construct(public string $name)
    {
        $this->body = str_repeat("item\0".$name, 1024);
    }

    public function handle(): void
    {
        check($this->body === str_repeat("item\0".$this->name, 1024), 'Job bytes changed across promotion');
        self::$runs[] = $this->name;
    }
}

function check(bool $ok, string $reason): void
{
    if (! $ok) {
        throw new RuntimeException($reason);
    }
}

function eventually(callable $ready, string $reason): void
{
    $deadline = microtime(true) + 25;
    do {
        if ($ready()) {
            return;
        }
        usleep(100000);
    } while (microtime(true) < $deadline);
    throw new RuntimeException($reason);
}

function owner(Redis $seed, int $slot): ?int
{
    foreach ($seed->rawCommand('CLUSTER', 'SLOTS') as [$low, $high, $primary]) {
        if ($slot >= $low && $slot <= $high) {
            return $primary[1];
        }
    }

    return null;
}

function ready(array $nodes): bool
{
    $replicas = 0;
    foreach ($nodes as $node) {
        $info = $node->rawCommand('CLUSTER', 'INFO');
        if (! str_contains($info, "cluster_state:ok\r\n") || ! str_contains($info, "cluster_known_nodes:6\r\n")) {
            return false;
        }
        $state = $node->info('replication');
        if ($state['role'] === 'slave') {
            $replicas++;
            if ($state['master_link_status'] !== 'up' || $state['master_sync_in_progress']) {
                return false;
            }
            // Replication can be live before cluster gossip reaches the
            // voters. A voter that still sees a primary denies promotion.
            $primary = $nodes[$state['master_port']] ?? null;
            if (! $primary) {
                return false;
            }
            $id = $node->rawCommand('CLUSTER', 'MYID');
            $primaryId = $primary->rawCommand('CLUSTER', 'MYID');
            foreach ($nodes as $observer) {
                $members = $observer->rawCommand('CLUSTER', 'REPLICAS', $primaryId);
                if (! is_array($members) || count($members) !== 1 || ! str_starts_with($members[0], $id.' ')) {
                    return false;
                }
            }
        } elseif ($state['connected_slaves'] !== 1) {
            return false;
        }
    }

    return $replicas === 3;
}

$client = getenv('REDIS_CLIENT');
check(in_array($client, ['phpredis', 'predis'], true), 'Invalid client');
$owned = explode("\n", trim((string) getenv('IDQ_TEST_NODE_IDS')));
check(count(array_unique($owned)) === 6, 'Start this test with scripts/failover.sh');
$seeds = [];
$nodes = [];
foreach (range(17500, 17505) as $i => $port) {
    $nodes[$port] = new Redis;
    $nodes[$port]->connect('127.0.0.1', $port, 2);
    check($nodes[$port]->info('server')['run_id'] === $owned[$i], 'Unexpected Redis instance');
    $seeds[] = ['host' => '127.0.0.1', 'port' => $port];
}
eventually(fn () => ready($nodes), 'Cluster not ready with three synchronized replicas');

chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
$prefix = 'promotion_'.bin2hex(random_bytes(10));
foreach ([
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
    'CACHE_STORE' => 'array',
    'QUEUE_CONNECTION' => 'redis',
    'REDIS_CLIENT' => $client,
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PORT' => '17500',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:",
] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}
final class PackedPromotionProbe extends PromotionProbe implements \Illuminate\Contracts\Queue\ShouldBeEncrypted {}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $error): never {
    fwrite(STDERR, $error.PHP_EOL);
    exit(1);
});

// Choose a queue whose slot moves with the Horizon records.
$name = $prefix.'-orders';
config([
    'database.redis' => [
        'client' => $client,
        'options' => ['cluster' => 'redis', 'prefix' => "$prefix:queue:"],
        'clusters' => ['jobs' => $seeds],
    ],
    'horizon.use' => 'jobs',
    'horizon.prefix' => '{'.$name.'}:horizon:',
    'id-queue.dashboard' => true,
    'queue.connections.promotion' => [
        'driver' => 'horizon-id',
        'connection' => 'jobs',
        'codec' => 'zstd',
        'compress_encrypted' => true,
        'pack_encrypted' => true,
        'lazy_events' => true,
        'queue' => $name,
        'retry_after' => 90,
        'mirror_bodies' => true,
        'dashboard_receipts' => true,
    ],
]);
Horizon::use('jobs');
$app->forgetInstance('redis');
$app->register(\IdQueue\ServiceProvider::class);
$clock = Carbon::now();
Carbon::setTestNow($clock);
$queue = app('queue')->connection('promotion');
$transport = $queue->getConnection();
$dashboard = app('redis')->connection('horizon');
$jobs = app(JobRepository::class);
check($transport->isCluster() && $dashboard->isCluster(), 'Expected two cluster connections');
$base = $queue->getQueue($name);
$seed = $nodes[17500];
$slot = $seed->rawCommand('CLUSTER', 'KEYSLOT', "$prefix:queue:".$base);
check($slot === $seed->rawCommand('CLUSTER', 'KEYSLOT', config('horizon.prefix').'pending_jobs'), 'Slots differ');
$old = owner($seed, $slot);
$replica = null;
foreach ($nodes as $port => $node) {
    if (($node->info('replication')['master_port'] ?? null) === $old) {
        $replica = $port;
        break;
    }
}
check($replica !== null, 'No replica for target primary');

$doneId = $queue->push(new PromotionProbe('done'));
$queue->pop()->fire();
$receiptId = $queue->push(new PackedPromotionProbe('receipt'));
$receipt = $queue->pop();
$store = new Store($transport, $base, true);
check($store->ack($receipt->member, $receipt->token, DashboardReceipts::header($receipt), $clock->timestamp - 1),
    'Missing interrupted completion receipt');
$activeId = $queue->push(new PromotionProbe('active'));
$active = $queue->pop();
$expiredId = $queue->push(new PackedPromotionProbe('expired'));
$expired = $queue->pop();
$retryId = $queue->push(new PackedPromotionProbe('retry'));
$queue->pop()->release(30);
$readyId = $queue->push(new PackedPromotionProbe('ready'));
check($queue->size() === 4 && $queue->reservedSize() === 2 && $queue->delayedSize() === 1, 'Unexpected initial queue');
foreach ([$receiptId, $expiredId, $retryId, $readyId] as $id) {
    check(str_starts_with($dashboard->hget($id, 'payload'), "IQ\x03\x01"), 'Expected packed encrypted record');
}
check(Codec::compression($dashboard->hget($readyId, 'payload')) === 'zstd', 'Expected compact Horizon record');

$crash = getenv('IDQ_CRASH_TEST') === '1';
check($nodes[$replica]->info('server')['run_id'] === $owned[$replica - 17500], 'Replica changed');
if ($crash) {
    // All prior commands have returned. A later same-slot marker on the direct
    // connection lets WAIT observe replication of the entire preceding backlog.
    $marker = "$prefix:queue:".$base.':replication-marker';
    check($nodes[$old]->set($marker, 'ready', 120), 'Replication marker failed');
    check($nodes[$old]->rawCommand('WAIT', 1, 5000) === 1, 'Replica has not caught up');

    // Signal only the dedicated process in this harness's private PID namespace.
    $container = (string) getenv('IDQ_TEST_DOCKER');
    check((bool) preg_match('/^[0-9a-f]{64}$/D', $container), 'Invalid container ID');
    check($nodes[$old]->info('server')['run_id'] === $owned[$old - 17500], 'Primary changed');
    $process = proc_open([
        'docker', 'exec', $container, 'sh', '-ec', <<<'SH'
pid=$(cat "/tmp/owned-pid-$1")
test "$pid" -gt 1
info=$(redis-cli -p "$1" info server | tr -d "\r")
echo "$info" | grep -qx "process_id:$pid"
echo "$info" | grep -qx "run_id:$2"
kill -9 "$pid"
SH,
        'idq-owned-primary', (string) $old, $owned[$old - 17500],
    ], [], $pipes);
    check(is_resource($process) && proc_close($process) === 0, 'Primary termination failed');
    unset($nodes[$old]);
} else {
    check((bool) $nodes[$replica]->rawCommand('CLUSTER', 'FAILOVER'), 'Promotion rejected');
}
eventually(static function () use ($nodes, $slot, $replica, $crash): bool {
    if (! $crash && ! ready($nodes)) {
        return false;
    }
    foreach ($nodes as $node) {
        if (! str_contains($node->rawCommand('CLUSTER', 'INFO'), "cluster_state:ok\r\n")
            || owner($node, $slot) !== $replica) {
            return false;
        }
    }
    return true;
}, 'Cluster did not converge after promotion');
if ($crash) {
    check($nodes[$replica]->get($marker) === 'ready', 'New primary lacks the replicated marker');
}

// Keep both warmed clients to exercise MOVED and a cold Lua script cache.
// The driver never retries Lua operations with potentially ambiguous outcomes.
// This test may repeat size() because its only effect is reading counters.
try {
    $queue->size();
} catch (RedisClusterException|\Predis\Connection\ConnectionException|\Predis\Connection\Resource\Exception\StreamInitException|\Predis\TimeoutException $error) {
    check($transport !== $queue->getConnection(), 'Stale queue connection was not purged');
}
$transport = $queue->getConnection();
check($queue->size() === 4 && $queue->reservedSize() === 2 && $queue->delayedSize() === 1, 'Lost queue state');
check($jobs->getJobs([$doneId])->sole()->status === 'completed', 'Lost completed Horizon state');
check($queue->repairDashboard() === 1 && $queue->repairDashboard() === 0, 'Receipt recovery failed');
check($jobs->getJobs([$receiptId])->sole()->status === 'completed', 'Lost interrupted completion');
$active->fire();
check($jobs->getJobs([$activeId])->sole()->status === 'completed', 'Live reservation failed across promotion');

// Remove one isolated primary field so the surviving mirror must repair it.
$readyMember = $transport->lindex($base, 0);
check($transport->hdel($base.':bodies', $readyMember) === 1, 'Could not remove test field');
$ready = $queue->pop();
check($ready->uuid() === $readyId && $transport->hexists($base.':bodies', $readyMember), 'Restore failed');
$ready->fire();
check($queue->pop() === null, 'Premature retry');

Carbon::setTestNow($clock->copy()->addSeconds(31));
$retry = $queue->pop();
check($retry->uuid() === $retryId && $retry->attempts() === 2, 'Delayed retry lost');
$retry->fire();
Carbon::setTestNow($clock->copy()->addSeconds(91));
$replacement = $queue->pop();
check($replacement->uuid() === $expiredId && $replacement->attempts() === 2, 'Expired reservation lost');
$expired->delete();
check(! $expired->acknowledged && $queue->reservedSize() === 1, 'Old token deleted a new reservation');
$replacement->fire();
check($queue->size() === 0 && $queue->pop() === null, 'Unexpected remaining jobs');
foreach ([':receipts', ':receipt-due', ':mirror', ':bodies', ':attempts', ':leases', ':quarantine'] as $key) {
    check(! $transport->exists($base.$key), 'Leaked key '.$key);
}
check(PromotionProbe::$runs === ['done', 'active', 'ready', 'retry', 'expired'], 'Job duplicated or missing');
foreach ([$doneId, $activeId, $expiredId, $retryId, $readyId, $receiptId] as $id) {
    check($jobs->getJobs([$id])->sole()->status === 'completed', "Missing completion $id");
}
// Simulate a disconnect after a write, including an ambiguous response. The
// next operation may reconnect, but the original write must run exactly once.
$executions = 0;
try {
    ClusterRecovery::run($transport, static function () use (&$executions, $transport, $base, $client) {
        $executions++;
        $transport->incr($base.':write-probe');
        throw $client === 'phpredis'
            ? new RedisClusterException('Synthetic disconnect after send')
            : new \Predis\Response\ServerException('CLUSTERDOWN Synthetic failure');
    });
    throw new RuntimeException('Expected the write failure to propagate');
} catch (RedisClusterException|\Predis\Response\ServerException $error) {
    check($executions === 1 && $transport !== $queue->getConnection(), 'Unsafe replay or stale connection');
    check((int) $queue->getConnection()->get($base.':write-probe') === 1, 'Unexpected write count');
}
if ($client === 'predis' && $crash) {
    // Force Predis 3.8's random first slot lookup to hit the dead seed.
    // A stream initialization failure carries no getConnection() method.
    for ($seed = 0; $seed < 1000; $seed++) {
        mt_srand($seed);
        if ($seeds[array_rand($seeds)]['port'] === $old) {
            break;
        }
    }
    check($seed < 1000, 'Cannot select dead seed');
    $reads = 0;
    $value = ClusterRecovery::run($queue->getConnection(), static function () use (&$reads, $seed, $queue, $base) {
        if (++$reads === 1) {
            mt_srand($seed);
            throw new \Predis\Connection\Resource\Exception\StreamInitException('Unavailable seed');
        }

        return $queue->getConnection()->get($base.':write-probe');
    }, true);
    check($reads === 2 && (int) $value === 1, 'Read did not recover after stream failure');
    $pool = $queue->getConnection()->client()->getConnection();
    check((new ReflectionProperty($pool, 'retryLimit'))->getValue($pool) === 0, 'Predis write retries left enabled');
}
$mode = $crash ? 'primary outage' : 'planned promotion';
echo "Redis Cluster ($client) $mode, $old to $replica on slot $slot. Delivery, leases, mirror and receipt checks passed.\n";
