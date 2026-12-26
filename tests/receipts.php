<?php

use IdQueue\DashboardReceipts;
use IdQueue\Store;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\JobPayload;

use function Orchestra\Testbench\container;

class ReceiptProbe
{
    public static int $runs = 0;
    public string $message;

    public function __construct()
    {
        $this->message = str_repeat("product\0", 1000);
    }

    public function tags(): array
    {
        return ['receipt:probe'];
    }

    public function handle(): void
    {
        self::$runs++;
    }
}

function check(bool $ok, string $why): void
{
    if (! $ok) {
        throw new RuntimeException($why);
    }
}

check(getenv('REDIS_PORT') === '16382', 'Use disposable loopback Redis');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
$prefix = 'receipt_'.bin2hex(random_bytes(8));
foreach ([
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:",
    'CACHE_STORE' => 'array',
    'QUEUE_CONNECTION' => 'redis',
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
config([
    'id-queue.dashboard' => true,
    'id-queue.inline_ack' => true,
    'queue.connections.recover' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'orders',
        'dashboard_receipts' => true, 'mirror_bodies' => true, 'required_codecs' => ['zstd'],
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$queue = app('queue')->connection('recover');
$jobs = app(JobRepository::class);
$r = $queue->getConnection();
$base = $queue->getQueue('orders');
$store = new Store($r, $base, true);
check($r->client() && config('database.redis.options.prefix') === "$prefix:queue:", 'Missing queue prefix');
app(TagRepository::class)->monitor('receipt:probe');
$now = Carbon::now();
Carbon::setTestNow($now);

foreach ([false, true] as $failed) {
    $id = $queue->push(new ReceiptProbe);
    $job = $queue->pop();
    $failed ? $job->fail(new RuntimeException('expected failure')) : $job->fire();
    check($jobs->getJobs([$id])->sole()->status === ($failed ? 'failed' : 'completed'), 'Normal terminal status');
    check(! $r->hlen($base.':receipts') && ! $r->zcard($base.':receipt-due'), 'Normal flow leaked receipts');
}
check(! $r->keys('*idq:inline:*') && ! app('redis')->connection('horizon')->keys('idq:inline:*'),
    'Receipt-backed ACK unexpectedly established an inline marker');

foreach ([false, true] as $failed) {
    $id = $queue->push(new ReceiptProbe);
    $job = $queue->pop();
    if ($failed) {
        $job->markAsFailed();
    }
    $header = DashboardReceipts::header($job);
    // Stop immediately after Redis acknowledges, before dispatching JobDeleted.
    check(! $store->ack($job->member, 'stale', $header, $now->timestamp), 'Stale receipt accepted');
    check(! $r->hlen($base.':receipts'), 'Stale receipt leaked');
    check($store->ack($job->member, $job->token, $header, $now->timestamp + 60), 'Ack failed');
    check($queue->size() === 0 && $queue->repairDashboard() === 0, 'Premature replay');
    check($jobs->getJobs([$id])->sole()->status === 'reserved', 'Expected interrupted write');
    if (! $failed) {
        app('redis')->connection('horizon')->del($id);
    }
    Carbon::setTestNow($now = $now->copy()->addSeconds(61));
    check($queue->repairDashboard() === 1, 'Missing replay');
    check($queue->repairDashboard() === 0, 'Replayed twice');
    $record = $jobs->getJobs([$id])->sole();
    check($record->status === ($failed ? 'failed' : 'completed'), 'Status not repaired');
    check(json_decode($record->payload, true)['attempts'] === 1, 'Attempts changed');
    check(! $r->hlen($base.':receipts') && ! $r->zcard($base.':receipt-due'), 'Replay leaked receipts');
    $jobs->pushed('recover', 'orders', new JobPayload($job->getRawBody()));
    check($jobs->getJobs([$id])->sole()->status === $record->status, 'Late pending event regressed status');
}
check(ReceiptProbe::$runs === 1, 'Replay executed user code');
echo "Horizon receipt replay, lease fencing and cleanup passed\n";

// Laravel 13 can forward a queue. Route changes must not move an existing
// lease, split a Horizon event from its body, or leak a failure receipt.
if (method_exists($queue, 'resolveQueue')) {
    $routes = $app['queue.routes'];
    $physical = 'tenant:{42}';
    $key = $queue->getQueue($physical);
    $routes->forward('alias', $physical);
    $routes->forward($physical, 'unrelated');
    $app['events']->listen([
        \Laravel\Horizon\Events\JobPending::class,
        \Laravel\Horizon\Events\JobPushed::class,
        \Laravel\Horizon\Events\JobReserved::class,
        \Laravel\Horizon\Events\JobReleased::class,
        \Laravel\Horizon\Events\JobDeleted::class,
        \Laravel\Horizon\Events\JobFailed::class,
        \Laravel\Horizon\Events\JobsMigrated::class,
    ], function ($event) use ($routes, $physical) {
        check($event->queue === $physical, 'Event followed a changed route');
        if ($event instanceof \Laravel\Horizon\Events\JobPending
            || $event instanceof \Laravel\Horizon\Events\JobsMigrated) {
            $routes->forward('alias', 'new-tenant');
        }
    });
    foreach ([false, true] as $failed) {
        $routes->forward('alias', $physical);
        $id = $queue->push(new ReceiptProbe, '', 'alias');
        check($queue->size('alias') === 0 && $r->llen($key) === 1, 'Job moved after dispatch');
        $routes->forward('alias', $physical);
        $job = $queue->pop('alias');
        check($job->getQueue() === 'alias', 'Logical job queue changed');
        $routes->forward('alias', 'new-tenant');
        $job->release(0);
        check($r->zcard($key.':delayed') === 1, 'Release followed a new route');
        $routes->forward('alias', $physical);
        $job = $queue->pop('alias');
        check($job->attempts() === 2 && $queue->size('alias') === 0, 'Migration route mismatch');
        check(json_decode(DashboardReceipts::header($job), true)['queue'] === $physical, 'Wrong replay queue');
        $failed ? $job->fail(new RuntimeException('expected failure')) : $job->delete();
        check($job->acknowledged && ! $r->zcard($key.':reserved'), 'Lost acknowledgement');
        check(! $r->hlen($key.':receipts') && ! $r->zcard($key.':receipt-due'), 'Route change leaked receipt');
        $record = $jobs->getJobs([$id])->sole();
        check($record->queue === $physical && $record->status === ($failed ? 'failed' : 'completed'),
            'Wrong history route or status');
    }
    // The original route can change while a worker is down. A stable
    // maintenance alias still reaches the exact queue holding its receipt.
    $routes->forward('alias', $physical);
    $routes->forward('old-orders', $physical);
    $id = $queue->push(new ReceiptProbe, '', 'alias');
    $routes->forward('alias', $physical);
    $job = $queue->pop('alias');
    $routes->forward('alias', 'new-tenant');
    $store = new Store($r, $key, true);
    check($store->ack($job->member, $job->token, DashboardReceipts::header($job), $now->timestamp),
        'Could not simulate post-ack interruption');
    check($queue->repairDashboard('alias') === 0, 'Retargeted route found an unrelated receipt');
    check($queue->repairDashboard('old-orders') === 1, 'Maintenance route missed the old receipt');
    check($jobs->getJobs([$id])->sole()->status === 'completed', 'Rerouted receipt not recovered');
    check(! $r->hlen($key.':receipts') && ! $r->zcard($key.':receipt-due'), 'Old receipt leaked');
    echo "Forwarded queue leases and dashboard receipts passed\n";
}
