<?php

use IdQueue\DashboardPayload;
use IdQueue\DashboardRepository;
use Illuminate\Contracts\Encryption\Encrypter;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Support\Str;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Horizon;
use Laravel\Horizon\JobPayload;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $why): void
{
    if (! $ok) {
        throw new RuntimeException($why);
    }
    $GLOBALS['checks']++;
}

function history(DashboardRepository $jobs, string $id): array
{
    $record = $jobs->findFailed($id);
    verify($record !== null, 'Missing failed parent');
    $refs = json_decode($record->retried_by, true, flags: JSON_THROW_ON_ERROR);
    verify(count($refs) === count(array_unique(array_column($refs, 'id'))), 'Duplicate retry reference');

    return array_column($refs, 'status', 'id');
}

$checks = 0;
$cluster = in_array('--cluster', $argv, true);
$client = getenv('REDIS_CLIENT');
verify(in_array($client, ['phpredis', 'predis'], true), 'Use PhpRedis or Predis');
verify(getenv('REDIS_PORT') === '16382', 'Use disposable Redis');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class HistoryProbe implements ShouldBeEncrypted
{
    public string $body;

    public function __construct(private array $labels = ['history:probe'])
    {
        $this->body = str_repeat('private-product-row', 400);
    }

    public function tags(): array
    {
        return $this->labels;
    }

    public function handle(): void {}
}

$prefix = 'history_'.bin2hex(random_bytes(8));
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
foreach (['default', 'horizon'] as $name) {
    $options = config("database.redis.$name");
    verify($options['host'] === '127.0.0.1' && (int) $options['port'] === 16382 && empty($options['url']), 'Unsafe Redis target');
}
if ($cluster) {
    $seeds = array_map(fn ($port) => ['host' => '127.0.0.1', 'port' => $port], [17400, 17401, 17402]);
    config(['database.redis' => [
        'client' => $client,
        'options' => ['cluster' => 'redis', 'prefix' => "$prefix:queue:"],
        'clusters' => ['default' => $seeds],
    ]]);
    Horizon::use('default');
    $app->forgetInstance('redis');
}
config([
    'id-queue.dashboard' => true,
    'horizon.trim.completed' => 15,
    'horizon.trim.monitored' => 5,
    'horizon.silenced_tags' => ['history:quiet'],
    'queue.connections.history' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'orders',
        'dashboard_receipts' => true, 'migration' => 'id', 'compress_encrypted' => true,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$q = app('queue')->connection('history');
$jobs = app(JobRepository::class);
$tags = app(TagRepository::class);
$r = app('redis')->connection('horizon');
$listener = \Laravel\Horizon\Listeners\MarkJobAsComplete::class;
if (hash_file('sha256', (new ReflectionClass($listener))->getFileName())
    === 'ea19483f7e4bd01a25d47d616bd09b0abac3fe85ca2902f54d20694c4d28d5d0') {
    verify(app($listener) instanceof \IdQueue\HorizonCompletion, 'Combined completion listener inactive');
}
if ($client === 'phpredis' || method_exists($r->client()->getCommandFactory(), 'getProcessor')) {
    verify(\IdQueue\Script::standardKeys($r), 'Stock Redis client did not use the compact ID argument');
}
verify($jobs instanceof DashboardRepository && \IdQueue\Compatibility\Framework::isCluster($r) === $cluster, 'Unexpected dashboard repository');
$watch = ['first' => 'history:1', 3 => 'missing', 7 => 'history:1', 'last' => "history:\0tag"];
verify($tags->monitored([]) === [] && $tags->monitored($watch) === [], 'Expected no monitored tags');
$tags->monitor('history:1');
$freshTags = new \IdQueue\HorizonTags(app('redis'));
verify($freshTags->monitored($watch) === ['first' => 'history:1', 7 => 'history:1'], 'Unexpected first tag lookup');
$longTag = str_repeat('a', 257);
$r->sadd('monitoring', $longTag, "history:\0tag", ...array_map(fn ($i) => 'history:'.$i, range(2, 256)));
foreach ([$watch, $watch, ['history:1'], [$longTag], [null, 0, true, 'history:2'], array_fill(0, 40, 'history:3')] as $query) {
    verify($tags->monitored($query) === array_intersect($query, $tags->monitoring()), 'Monitoring result differs from Horizon');
}
$tags->stopMonitoring('history:1');
verify($tags->monitored($watch) === ['last' => "history:\0tag"], 'Stale tag monitoring after removal');
$r->del('monitoring');
verify($tags->monitored($watch) === [], 'Expected an empty monitoring set after deletion');

// The per-tag list reflects monitoring at dispatch. The monitored index and
// retention reflect the latest selection when the worker finishes. Use a
// shorter monitored TTL to catch implementations that keep the longer one.
$tags->monitor('history:unrelated');
foreach ([
    'start' => [['history:other', 'history:change'], 'history:change'],
    'stop' => [['history:change'], 'history:change'],
    'silenced' => [['history:quiet', "history:\0tag"], "history:\0tag"],
    'expired' => [['history:expired'], 'history:expired'],
    'long' => [[$longTag], $longTag],
    'numeric' => [[42], '42'],
    'many' => [array_map(fn ($n) => "history:many:$n", range(1, 33)), 'history:many:33'],
] as $case => [$labels, $tag]) {
    $monitorAtDispatch = $case === 'stop';
    $monitorAtCompletion = ! $monitorAtDispatch;
    $silenced = $case === 'silenced';
    if ($monitorAtDispatch) {
        $tags->monitor($tag);
    }
    $id = $q->push(new HistoryProbe($labels));
    $job = $q->pop();
    if ($case === 'expired') {
        $r->expire($id, 0);
    }
    $monitorAtCompletion ? $tags->monitor($tag) : $tags->stopMonitoring($tag);
    $job->fire();
    verify(in_array($id, $tags->jobs($tag), true) === $monitorAtDispatch,
        "Completion changed the dispatch tag list for $case");
    verify(is_numeric($r->zscore('monitored_jobs', $id)) === $monitorAtCompletion,
        "Stale monitored index for $case");
    verify(is_numeric($r->zscore('silenced_jobs', $id)) === $silenced
        && is_numeric($r->zscore('completed_jobs', $id)) === ! $silenced
        && ! is_numeric($r->zscore('pending_jobs', $id)), "Wrong completion index for $case");
    $record = $jobs->getJobs([$id])->sole();
    verify($record->status === 'completed' && json_decode($record->payload, true)['tags'] === $labels,
        "Lost completion or tags for $case");
    $minutes = $monitorAtCompletion ? 5 : 15;
    verify(abs($r->ttl($id) - $minutes * 60) < 10, "Wrong completion TTL for $case");
    $tags->stopMonitoring($tag);
}
$tags->stopMonitoring('history:unrelated');

$tags->monitor('history:probe');
$probe = new HistoryProbe;

// Only the two raw hash timestamps are optional. Horizon must still show
// the same fields and fence an earlier dispatch of the same UUID.
$original = $q->push($probe);
$q->pop()->fire();
verify(is_numeric($r->hget($original, 'created_at')) && is_numeric($r->hget($original, 'updated_at')),
    'Default history lost its timestamps');
$fields = array_keys((array) $jobs->getJobs([$original])->sole());
config(['id-queue.dashboard_timestamps' => false]);
$checkHistory = function (string $id, string $status, int $attempts) use ($jobs, $r, $fields): object {
    verify(! $r->hexists($id, 'created_at') && ! $r->hexists($id, 'updated_at'),
        "Unexpected raw timestamps on $status");
    $record = $jobs->getJobs([$id])->sole();
    $data = json_decode($record->payload, true, flags: JSON_THROW_ON_ERROR);
    verify(array_keys((array) $record) === $fields && $record->id === $id && $record->status === $status
        && $data['attempts'] === $attempts, "Changed Horizon fields on $status");
    verify(is_numeric($data['pushedAt']) && $r->hget($id, 'iq_pushed') === (string) $data['pushedAt']
        && $r->ttl($id) > 0, "Missing dispatch marker or retention on $status");

    return $record;
};
$id = $q->push($probe);
$checkHistory($id, 'pending', 0);
$reserved = $q->pop();
$record = $checkHistory($id, 'reserved', 1);
verify(is_numeric($record->reserved_at), 'Lost reservation time');
$late = new JobPayload($record->payload);
$late->set(['pushedAt' => '1', 'attempts' => 9]);
$jobs->completed(new DashboardPayload($late, 'history', 'orders'));
$checkHistory($id, 'reserved', 1);
$reserved->release(0);
verify((string) $checkHistory($id, 'pending', 1)->delay === '0', 'Lost release delay');
$q->pop()->fire();
verify(is_numeric($checkHistory($id, 'completed', 2)->completed_at), 'Lost completion time');
verify($jobs->getJobs([$original, $id])->pluck('id')->all() === [$original, $id], 'Mixed history page lost a job');

// A worker may have reloaded configuration between two delayed dispatches.
// Each row should follow its own layout through the same migration script.
$lean = $q->later(0, $probe);
config(['id-queue.dashboard_timestamps' => true]);
$timed = $q->later(0, $probe);
$r->hset($timed, 'updated_at', '1');
config(['id-queue.dashboard_timestamps' => false]);
$first = $q->pop();
verify((float) $r->hget($timed, 'updated_at') > 1 && ! $r->hexists($lean, 'updated_at'),
    'Mixed migration changed the timestamp layout');
$first->fire();
config(['id-queue.dashboard_timestamps' => true]);
$q->pop()->fire();
$checkHistory($lean, 'completed', 1);
verify(is_numeric($r->hget($timed, 'created_at')) && is_numeric($r->hget($timed, 'updated_at')),
    'Mixed workers lost the original timestamp layout');

// queue:retry may use the same UUID as a record written before the switch.
$raw = $jobs->getJobs([$timed])->sole()->payload;
config(['id-queue.dashboard_timestamps' => false]);
$q->pushRaw($raw);
$checkHistory($timed, 'pending', 1);
$q->pop()->fire();
$checkHistory($timed, 'completed', 2);

// Preserve timestamps if the repository requests them, and keep the legacy
// JSON path intact even when the application opts out for compact records.
$jobs->keys[] = 'updated_at';
$requested = $q->push($probe);
verify(is_numeric($r->hget($requested, 'created_at')) && is_numeric($r->hget($requested, 'updated_at')),
    'Requested timestamps were omitted');
array_pop($jobs->keys);
$q->pop()->fire();
$json = new JobPayload($raw);
$jobs->pushed('history', 'orders', $json);
verify($r->hget($timed, 'payload') === $raw && is_numeric($r->hget($timed, 'created_at'))
    && is_numeric($r->hget($timed, 'updated_at')), 'JSON dispatch lost stock fields');
$jobs->completed($json);

// Old workers update only updated_at when reserving a timestamp-free job.
// Keep that field current until its record expires or the UUID is reused.
$id = $q->push($probe);
$r->hset($id, 'updated_at', '1');
$job = $q->pop();
verify((float) $r->hget($id, 'updated_at') > 1, 'Mixed worker left a stale update time');
$job->fire();
$raw = $jobs->getJobs([$id])->sole()->payload;
$r->hdel($id, 'status');
$r->hset($id, 'created_at', '1');
$q->pushRaw($raw);
$checkHistory($id, 'pending', 1);
$q->pop()->fire();
$checkHistory($id, 'completed', 2);

// Exercise both reservation and terminal rebuilds after hash expiry.
foreach ([false, true] as $fail) {
    $id = $q->push($probe);
    $r->del($id);
    $reserved = $q->pop();
    $checkHistory($id, 'reserved', 1);
    $r->del($id);
    if ($fail) {
        $reserved->fail(new RuntimeException('restore without timestamps'));
        verify(is_numeric($checkHistory($id, 'failed', 1)->failed_at), 'Lost failure time');
    } else {
        $reserved->fire();
        $checkHistory($id, 'completed', 1);
    }
}
config(['id-queue.dashboard_timestamps' => true]);

// Do not rely on the reservation event having reached the dashboard.
// A release or completion must still replace a stale or absent counter.
foreach ([null, '0', '1'] as $previous) {
    $id = $q->push($probe);
    $reserved = $q->pop();
    if ($previous === null) {
        $r->hdel($id, 'iq_attempts');
    } else {
        $r->hset($id, 'iq_attempts', $previous);
    }
    $reserved->release(0);
    verify($r->hget($id, 'iq_attempts') === '1' && $r->hget($id, 'status') === 'pending',
        'Release missed the current attempt');
    $retried = $q->pop();
    verify($retried->attempts() === 2, 'Retry did not increment the attempt');
    if ($previous === null) {
        $r->hdel($id, 'iq_attempts');
    } elseif ($previous === '0') {
        $r->hset($id, 'iq_attempts', '1');
    }
    $retried->fire();
    verify($r->hget($id, 'iq_attempts') === '2' && $r->hget($id, 'status') === 'completed'
        && is_numeric($r->zscore('monitored_jobs', $id)), 'Completion lost the retry attempt or index');
}

// Check restoration offsets on all three completion paths. A hash may
// have lost one field even if the status and dispatch timestamp remain.
foreach (['id', 'payload'] as $missing) {
    foreach ([false, true] as $fail) {
        $id = $q->push($probe);
        $r->hdel($id, $missing);
        $reserved = $q->pop();
        verify($r->hget($id, 'id') === $id && str_starts_with($r->hget($id, 'payload'), "IQ\x02"),
            'Reservation left a partial hash');
        $r->hdel($id, $missing);
        if ($fail) {
            $reserved->fail(new class('restore failure') extends RuntimeException {
                public function context(): array
                {
                    return ['reason' => 'probe'];
                }
            });
            verify(str_contains($r->hget($id, 'exception'), 'restore failure')
                && json_decode($r->hget($id, 'context'), true) === ['reason' => 'probe'], 'Failure fields shifted');
        } else {
            $reserved->fire();
            verify(is_numeric($r->zscore('monitored_jobs', $id)), 'Missing monitored completion');
        }
        $restored = $jobs->getJobs([$id])->sole();
        verify($restored->status === ($fail ? 'failed' : 'completed')
            && $restored->connection === 'history' && $restored->queue === 'orders', 'Restored wrong status or route');
        $restoredBody = json_decode($restored->payload, true, flags: JSON_THROW_ON_ERROR);
        verify($restoredBody['attempts'] === 1 && $restoredBody['uuid'] === $id, 'Restored wrong attempt or UUID');
    }
}

// The dashboard hash may have expired by reservation or completion. Both
// fallback paths should use the same codec settings as the initial write.
$parent = $q->push($probe);
$r->del($parent);
$job = $q->pop();
verify(str_starts_with($r->hget($parent, 'payload'), "IQ\x02"), 'Lost encrypted compression on reserve');
$r->del($parent);
$job->fail(new RuntimeException('first failure'));
verify(str_starts_with($r->hget($parent, 'payload'), "IQ\x02"), 'Lost encrypted compression on failure');
$failed = $jobs->findFailed($parent);
$body = json_decode($failed->payload, true, flags: JSON_THROW_ON_ERROR);
verify(app(Encrypter::class)->decrypt($body['data']['command']) === serialize($probe), 'Unreadable restored command');

// A raw producer may use any string ID. Neither the Redis prefix nor the
// shape of a Laravel-generated UUID should affect hashes or index members.
$failedIndexes = ['failed_jobs', 'recent_failed_jobs', 'failed:history:probe'];
foreach (['0', '000123', '92233720368547758081', '注文:{east}/café:?#', str_repeat('long:', 64).'end'] as $custom) {
    $raw = json_encode(array_replace($body, [
        'id' => $custom, 'uuid' => $custom, 'attempts' => 0,
    ]), JSON_THROW_ON_ERROR);
    verify($q->pushRaw($raw) === $custom && $r->hget($custom, 'id') === $custom,
        'Raw dispatch changed the job ID');
    foreach (['recent_jobs', 'pending_jobs'] as $index) {
        verify(is_numeric($r->zscore($index, $custom)), "Missing exact ID in $index");
    }
    $r->del($custom);
    $job = $q->pop();
    verify($job->getJobId() === $custom && $r->hget($custom, 'id') === $custom,
        'Reservation rebuilt the wrong job ID');
    $r->del($custom);
    $job->fail(new RuntimeException('custom ID failure'));
    verify($jobs->findFailed($custom)?->id === $custom && ! is_numeric($r->zscore('pending_jobs', $custom)),
        'Failure rebuilt the wrong ID or left it pending');
    foreach ($failedIndexes as $index) {
        verify(is_numeric($r->zscore($index, $custom)), "Missing failed ID in $index");
    }

    $q->pushRaw($raw);
    foreach ($failedIndexes as $index) {
        verify(! is_numeric($r->zscore($index, $custom)), "Retry retained the old ID in $index");
    }
    $job = $q->pop();
    $r->del($custom);
    $job->fire();
    $completed = $jobs->getJobs([$custom])->sole();
    verify($completed->id === $custom && $completed->status === 'completed'
        && ! is_numeric($r->zscore('pending_jobs', $custom)), 'Retry lost the exact job ID');
    foreach (['completed_jobs', 'monitored_jobs'] as $index) {
        verify(is_numeric($r->zscore($index, $custom)), "Missing completed ID in $index");
    }
}

// A custom processor can add a suffix instead of just a prefix. Index
// members must always contain the original ID, even on a warm connection.
if ($client === 'predis' && method_exists($r->client()->getCommandFactory(), 'getProcessor')) {
    $factory = $r->client()->getCommandFactory();
    $processor = $factory->getProcessor();
    $custom = '=000123';
    $event = new DashboardPayload(new JobPayload(json_encode(array_replace($body, [
        'id' => $custom, 'uuid' => $custom, 'attempts' => 1,
    ]), JSON_THROW_ON_ERROR)), 'history', 'orders');
    try {
        $factory->setProcessor(new class((string) $processor) extends \Predis\Command\Processor\KeyPrefixProcessor
        {
            public function process(\Predis\Command\CommandInterface $command): void
            {
                parent::process($command);
                if (in_array($command->getId(), ['EVALSHA', 'EVAL'], true)) {
                    $args = $command->getArguments();
                    $args[2] .= ':suffix';
                    $command->setRawArguments($args);
                }
            }
        });
        verify(! \IdQueue\Script::standardKeys($r), 'Custom processor incorrectly used a key suffix');
        $jobs->pushed('history', 'orders', $event);
        $jobs->completed($event);
    } finally {
        $factory->setProcessor($processor);
    }
    verify($r->hget($custom.':suffix', 'id') === $custom
        && is_numeric($r->zscore('recent_jobs', $custom)) && is_numeric($r->zscore('completed_jobs', $custom)),
        'Custom key processor changed the indexed job ID');
}

// Horizon creates the link after publishing. Both completion orders must
// produce the same history, and repeating a link must not reset its status.
$expected = [];
foreach ([false, true] as $failedChild) {
    foreach ([false, true] as $finishFirst) {
        $child = (string) Str::uuid();
        $json = json_encode(array_replace($body, [
            'id' => $child, 'uuid' => $child, 'retry_of' => $parent, 'attempts' => 0,
        ]), JSON_THROW_ON_ERROR);
        $q->pushRaw($json);
        if (! $finishFirst) {
            $jobs->storeRetryReference($parent, $child);
            verify(history($jobs, $parent)[$child] === 'pending', 'Initial reference lost');
        }
        $job = $q->pop();
        $failedChild ? $job->fail(new RuntimeException('retry failed')) : $job->fire();
        $jobs->storeRetryReference($parent, $child);
        $jobs->storeRetryReference($parent, $child);
        $expected[$child] = $failedChild ? 'failed' : 'completed';
        verify(history($jobs, $parent) === $expected, 'Retry order changed parent status');
    }
}

// A Laravel queue:retry of the original UUID can race old release and
// migration notifications. Neither a late ID nor a late JSON event may
// overwrite the new job, including after its dashboard hash was rebuilt.
$stale = new JobPayload($failed->payload);
$stale->set(['attempts' => 9, 'pushedAt' => '1']);
$compact = new DashboardPayload($stale, 'history', 'orders');
$q->pushRaw(json_encode(array_replace($body, ['attempts' => 0]), JSON_THROW_ON_ERROR));
verify(! in_array($parent, $tags->jobs('failed:history:probe'), true), 'Stale failed tag after queue:retry');
$r->del($parent);
$current = $q->pop();
$before = $r->hget($parent, 'payload');
$jobs->migrated('history', 'orders', collect([$compact, $stale, $compact]));
$jobs->released('history', 'orders', $compact, 10);
$jobs->reserved('history', 'orders', $stale);
$jobs->failed(new RuntimeException('late failure'), 'history', 'orders', $compact);
$jobs->completed($stale);
$jobs->remember('history', 'orders', $stale);
$jobs->failed(new RuntimeException('late JSON failure'), 'history', 'orders', $stale);
$record = $jobs->getJobs([$parent])->sole();
verify($record->status === 'reserved', 'Late event displaced newer reservation');
verify($r->hget($parent, 'payload') === $before, 'Late event replaced compact payload');
verify(json_decode($record->payload, true)['attempts'] === 1, 'Late event replaced new attempts');
$current->fire();
verify($jobs->getJobs([$parent])->sole()->status === 'completed', 'Stale attempt prevented completion');
verify($jobs->findFailed($parent) === null, 'Stale failure appeared as retryable');

// Missing history must not consume a position. Repeated UUIDs retain
// independent indexes and do not expose the internal attempt counter.
verify($jobs->getJobs([])->isEmpty(), 'Empty dashboard page returned records');
$absent = (string) Str::uuid();
verify($jobs->getJobs([$absent], 8)->isEmpty(), 'Missing single record returned a job');
$single = $jobs->getJobs([7 => $parent], 8)->sole();
verify($single->index === 8 && $single->id === $parent && $single->status === 'completed',
    'Single record lost fields or offset');
verify(! property_exists($single, 'iq_attempts') && json_decode($single->payload, true)['attempts'] === 1,
    'Single record exposed the internal format');
$page = $jobs->getJobs([$absent, $parent, $absent, $parent], 15);
verify($page->pluck('index')->all() === [15, 16], 'Duplicate history lost its page position');
foreach ($page as $item) {
    verify($item->id === $parent && ! property_exists($item, 'iq_attempts'), 'Incorrect dashboard fields');
    $data = json_decode($item->payload, true, flags: JSON_THROW_ON_ERROR);
    verify($data['attempts'] === 1, 'Unexpected attempt count in repeated history');
}

$r->del($parent);
$jobs->storeRetryReference($parent, (string) Str::uuid());
verify(! $r->exists($parent), 'Late retry recreated an expired parent without TTL');
echo "PASS $client ".($cluster ? 'cluster' : 'standalone')." $checks dashboard history checks\n";
