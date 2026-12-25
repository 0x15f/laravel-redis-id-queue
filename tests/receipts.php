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
