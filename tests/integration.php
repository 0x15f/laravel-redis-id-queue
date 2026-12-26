<?php

// REDIS_PORT=16382 REDIS_CLIENT=phpredis php integration.php /path/to/horizon
// Repeat with REDIS_CLIENT=predis. Run against an unmodified Laravel Horizon checkout with Testbench.
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Events\CallQueuedListener;
use IdQueue\Codec;
use Illuminate\Queue\Events\JobProcessed;
use Illuminate\Support\Carbon;
use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\Worker;
use Illuminate\Queue\WorkerOptions;
use Laravel\Horizon\Jobs\RetryFailedJob;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }

    $GLOBALS['checks']++;
}

$checks = 0;
check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass the Horizon root path');
check(getenv('REDIS_PORT') === '16382', 'Use a dedicated disposable Redis on loopback port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class CompressionProbe
{
    public static array $handled = [];
    public static bool $fail = false;

    public function __construct(private string $text, public ?string $batchId = null)
    {
    }

    public function handle(): void
    {
        if (self::$fail) {
            throw new RuntimeException('Intentional integration test failure');
        }

        self::$handled[] = $this->text;
    }
}

class ListenerProbe
{
    public function handle(string $text): void
    {
        CompressionProbe::$handled[] = $text;
    }
}

class EncryptedProbe extends CompressionProbe implements ShouldBeEncrypted
{
}

function payload(string $raw): array
{
    return json_decode($raw, true, flags: JSON_THROW_ON_ERROR);
}

function expanded(array $body, string $expected, string $stage): void
{
    check(! isset($body['data']['commandCompression']) && $body['data']['command'] === $expected, "$stage command mismatch");
}

function stored($redis, string $key, string $codec): string
{
    $bodies = $redis->hvals("$key:bodies");
    check(count($bodies) === 1, 'Expected a single binary body');
    check(Codec::compression($bodies[0]) === $codec, "Expected $codec storage");

    return $bodies[0];
}

function drained($queue, $redis, string $key): void
{
    check($queue->size() === 0 && $queue->reservedSize() === 0 && $queue->delayedSize() === 0, 'Queue did not drain');
    foreach (['bodies', 'attempts', 'leases'] as $field) {
        check((int) $redis->hlen("$key:$field") === 0, "Stale $field records after cleanup");
    }
    check((int) $redis->llen("$key:notify") === 0, 'Orphaned wakeup');
}

function dashboard($store, string $id, string $command, string $status): void
{
    if ($store) {
        check($store->hget($id, 'status') === $status, "Horizon job status should be $status");
        expanded(payload($store->hget($id, 'payload')), $command, "Horizon $status");
    }
}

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
$app->register(\IdQueue\ServiceProvider::class);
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

$failures = [];
$app['events']->listen(JobFailed::class, function (JobFailed $event) use (&$failures) {
    $failures[] = $event;
});

$processed = [];
$app['events']->listen(JobProcessed::class, function (JobProcessed $event) use (&$processed) {
    $processed[] = $event->job->getJobId();
});
$worker = app('queue.worker');
$workerOptions = new WorkerOptions(sleep: 0, maxTries: 1);

// A reader with the option disabled must still discover all sparse queues.
config(['queue.connections.invalid-counter' => ['driver' => 'redis-id', 'sparse_attempts' => 'false']]);
try {
    $manager->connection('invalid-counter');
    throw new LogicException('Accepted a non-boolean sparse_attempts value');
} catch (InvalidArgumentException $error) {
    check(str_contains($error->getMessage(), 'sparse_attempts'), 'Wrong validation error');
}

foreach (['redis-id', 'horizon-id'] as $driver) {
    $options = ['driver' => $driver, 'queue' => 'sparse', 'connection' => 'default', 'codec' => 'zstd'];
    config(["queue.connections.$driver-writer" => ['sparse_attempts' => true] + $options,
        "queue.connections.$driver-reader" => $options]);
    $writer = $manager->connection("$driver-writer");
    $reader = $manager->connection("$driver-reader");
    $ready = 'sparse:*{α}';
    $later = 'sparse:[later]';
    $a = $writer->push(new CompressionProbe('ready'), '', $ready);
    $b = $writer->later(60, new CompressionProbe('later'), '', $later);
    foreach ([$ready, $later] as $name) {
        check(! $redis->exists($writer->getQueue($name).':attempts'), 'Fresh queue has counters');
    }
    check($reader->allPendingJobs()->sole()->uuid === $a && $reader->allDelayedJobs()->sole()->uuid === $b,
        'Sparse queue missing from aggregate inspection');
    $job = $reader->pop($ready);
    check($job->attempts() === 1 && $reader->allReservedJobs()->sole()->uuid === $a, 'Sparse reservation lost');
    $job->release(0);
    $job = $writer->pop($ready);
    check($job->attempts() === 2, 'Sparse retry lost its attempt');
    $job->delete();
    check($reader->clear($later) === 1 && $reader->totalSize() === 0, 'Sparse queues not drained');
}

foreach (['redis-id', 'horizon-id'] as $driver) {
    foreach (['none', 'zstd', 'lz4'] as $codec) {
        $name = "$driver-$codec";
        config(["queue.connections.$name" => [
            'driver' => $driver,
            'queue' => $name,
            'connection' => 'default',
            'retry_after' => 90,
            'codec' => $codec,
            'threshold' => 1024,
        ]]);
        $queue = $manager->connection($name);
        $store = $driver === 'horizon-id' ? $dashboard : null;
        $key = $queue->getQueue(null);
        $text = str_repeat("SKU 124 / café — \0\"quoted\"\n", 320);
        $probe = new CompressionProbe($text, 'batch-123');
        $command = serialize($probe);
        $small = new CompressionProbe('tiny');
        $id = $queue->push($probe);
        $wire = stored($redis, $key, $codec);
        check($codec === 'none' || strlen($wire) < strlen($command), 'Expected compact storage');
        check(strlen($redis->lindex($key, 0)) < 256, 'Ready list contains a full job');
        $pending = $queue->pendingJobs()->sole();
        expanded($pending->payload, $command, 'pending inspection');
        $expected = \IdQueue\Compatibility\Framework::inspected(
            json_encode($pending->payload, JSON_THROW_ON_ERROR), $pending->queue
        );
        check($pending == $expected && $pending->uuid === $id, 'Inspection differs from the JSON representation');
        check($pending->attempts === 0 && $pending->payload['data']['batchId'] === 'batch-123', 'Missing metadata');
        dashboard($store, $id, $command, 'pending');

        $job = $queue->pop();
        check($job->attempts() === 1 && $job->getJobId() === $id, 'Incorrect first reservation');
        expanded(payload($job->getRawBody()), $command, 'original');
        expanded(payload($job->getReservedJob()), $command, 'reserved');
        check(payload($job->getReservedJob())['attempts'] === 1, 'Missing attempt increment');
        $reserved = $queue->reservedJobs()->sole();
        expanded($reserved->payload, $command, 'reserved inspection');
        check($reserved->attempts === 1, 'Wrong reserved attempts');
        dashboard($store, $id, $command, 'reserved');

        $job->release(0);
        check($queue->reservedSize() === 0 && $queue->delayedSize() === 1, 'Release left a stale reservation');
        check(stored($redis, $key, $codec) === $wire, 'Release rewrote the body');
        $released = $queue->delayedJobs()->sole();
        expanded($released->payload, $command, 'released inspection');
        check($released->attempts === 1, 'Release reset attempts');
        dashboard($store, $id, $command, 'pending');
        $job = $queue->pop();
        check($job->attempts() === 2, 'Incorrect second reservation');
        $job->fire();
        check(CompressionProbe::$handled === [$text], 'Released job failed to execute');
        dashboard($store, $id, $command, 'completed');
        drained($queue, $redis, $key);

        $laterId = $queue->later(60, $probe);
        stored($redis, $key, $codec);
        check($queue->pop() === null, 'Delayed job popped early');
        expanded($queue->delayedJobs()->sole()->payload, $command, 'delayed inspection');
        Carbon::setTestNow(Carbon::now()->addSeconds(61));
        try {
            $processed = [];
            $worker->runNextJob($name, $name, $workerOptions);
            check($processed === [$laterId] && CompressionProbe::$handled === [$text, $text], 'Delayed worker failed');
            dashboard($store, $laterId, $command, 'completed');
        } finally {
            Carbon::setTestNow();
        }
        drained($queue, $redis, $key);

        $leaseId = $queue->push($probe);
        $stale = $queue->pop();
        Carbon::setTestNow(Carbon::now()->addSeconds(91));
        try {
            $live = $queue->pop();
            check($live && $live->getJobId() === $leaseId && $live->attempts() === 2, 'Expired lease did not migrate');
            $stale->release(0);
            check($queue->delayedSize() === 0 && $queue->reservedSize() === 1, 'Late release displaced current lease');
            $stale->delete();
            check($queue->reservedSize() === 1 && $queue->reservedJobs()->sole()->attempts === 2, 'Late acknowledgment deleted current lease');
            stored($redis, $key, $codec);
            dashboard($store, $leaseId, $command, 'reserved');
            $live->delete();
        } finally {
            Carbon::setTestNow();
        }
        drained($queue, $redis, $key);

        $queue->push(new EncryptedProbe($text));
        stored($redis, $key, 'none');
        $job = $queue->pop();
        $encrypted = $job->payload()['data'];
        check(! isset($encrypted['commandCompression']) && ! str_starts_with($encrypted['command'], 'O:'), 'Expected ciphertext');
        $job->fire();
        check(CompressionProbe::$handled === [$text, $text, $text], 'Encrypted job failed');
        drained($queue, $redis, $key);

        CompressionProbe::$handled = [];
        $listener = new CallQueuedListener(ListenerProbe::class, 'handle', [$text]);
        $queue->bulk([$probe, $small, $listener]);
        check($queue->pendingSize() === 3 && (int) $redis->hlen("$key:bodies") === 3, 'Bulk enqueue lost jobs');
        foreach ([$probe, $small, $listener] as $expected) {
            $job = $queue->pop();
            expanded($job->payload(), serialize($expected), 'bulk');
            $job->fire();
        }
        check(CompressionProbe::$handled === [$text, 'tiny', $text], 'Bulk dispatch order or data mismatch');
        drained($queue, $redis, $key);

        $failures = [];
        $failedId = $queue->push($probe);
        CompressionProbe::$fail = true;
        if (property_exists(Worker::class, 'reportJobExceptions')) {
            Worker::$reportJobExceptions = false;
        }
        try {
            $worker->runNextJob($name, $name, $workerOptions);
        } finally {
            if (property_exists(Worker::class, 'reportJobExceptions')) {
                Worker::$reportJobExceptions = true;
            }
            CompressionProbe::$fail = false;
        }
        check(count($failures) === 1 && $failures[0]->job->getJobId() === $failedId, 'Missing worker failure');
        check($failures[0]->exception->getMessage() === 'Intentional integration test failure', 'Unexpected exception');
        check($failures[0]->job->hasFailed() && $failures[0]->job->isDeleted(), 'Failed job not removed');
        $failedBody = $failures[0]->job->getRawBody();
        expanded(payload($failedBody), $command, 'failure event');
        dashboard($store, $failedId, $command, 'failed');
        drained($queue, $redis, $key);
        if ($store) {
            $app->call([new RetryFailedJob($failedId), 'handle']);
        } else {
            $queue->pushRaw($failedBody);
        }
        stored($redis, $key, $codec);
        $job = $queue->pop();
        check($job->attempts() === 1, 'Retry retained attempts');
        if ($store) {
            check($job->payload()['retry_of'] === $failedId, 'Missing Horizon retry relationship');
        }
        expanded($job->payload(), $command, 'retry');
        $job->fire();
        dashboard($store, $job->getJobId(), $command, 'completed');
        check(CompressionProbe::$handled === [$text, 'tiny', $text, $text], 'Retried job failed');
        drained($queue, $redis, $key);

        $queue->push($probe);
        $member = $redis->lindex($key, 0);
        $damaged = "\0invalid frame";
        $redis->hset("$key:bodies", $member, $damaged);
        $healthyId = $queue->push($small);
        try {
            $queue->pop();
            throw new RuntimeException('Damaged queue body accepted');
        } catch (UnexpectedValueException $e) {
            check(str_contains($e->getMessage(), 'Invalid queue frame'), 'Unexpected frame error');
        }
        check($redis->hget("$key:quarantine", $member) === $damaged, 'Damaged bytes not quarantined');
        check($queue->reservedSize() === 0 && $queue->pendingSize() === 1, 'Quarantine blocked healthy jobs');
        $healthy = $queue->pop();
        check($healthy->getJobId() === $healthyId, 'Lost next job after damaged frame');
        $healthy->delete();
        drained($queue, $redis, $key);

        $queue->push($small);
        stored($redis, $key, 'none');
        $queue->later(60, $probe);
        $queue->push($probe);
        $queue->pop();
        check($queue->totalSize() === 3, 'Total queue count mismatch');
        check($queue->totalPendingSize() === 1, 'Total pending count mismatch');
        check($queue->totalDelayedSize() === 1, 'Total delayed count mismatch');
        check($queue->totalReservedSize() === 1, 'Total reserved count mismatch');
        check($queue->clear() === 3, 'Clear count mismatch');
        check($redis->hget("$key:quarantine", $member) === $damaged, 'Clear erased quarantine');
        $redis->hdel("$key:quarantine", $member);
        drained($queue, $redis, $key);
        CompressionProbe::$handled = [];
        echo "PASS $client $name\n";
    }
}

// Verify the JSON snapshot across the object fast path, payload hooks and
// the mature Laravel/Redis event APIs. No serialization hook may run twice.
final class HookMetadata implements JsonSerializable
{
    public int $calls = 0;

    public function jsonSerialize(): mixed
    {
        return ['calls' => ++$this->calls, 'level' => 1.0];
    }
}

$queued = [];
$migrated = [];
$app['events']->listen(\Illuminate\Queue\Events\JobQueued::class, function ($event) use (&$queued) {
    $queued[] = payload($event->payload);
});
$app['events']->listen(\Laravel\Horizon\Events\JobsMigrated::class, function ($event) use (&$migrated) {
    foreach ($event->payloads as $body) {
        check(payload($body->value) === $body->decoded, 'Migration emitted inconsistent JSON');
        $migrated[] = $body->id();
    }
});

$hook = [];
\Illuminate\Queue\Queue::createPayloadUsing(function () use (&$hook) {
    return $hook;
});

foreach (['redis-id-zstd', 'horizon-id-zstd'] as $name) {
    $queue = $manager->connection($name);
    $key = $queue->getQueue(null);
    $probe = new CompressionProbe(str_repeat("multi/bÿte\0", 8192));
    $object = new HookMetadata;
    foreach ([['field' => 'simple'], ['extra' => $object], ['nested' => ['price' => 1.0]]] as $hook) {
        $id = $queue->later(0, $probe);
        $input = array_pop($queued);
        $job = $queue->pop();
        check($job->getJobId() === $id && $input['id'] === $id, 'ID mismatch');
        check(strlen($job->member) === 22 && strlen($job->token) === 22, 'Non-compact ID or lease');
        check(array_intersect_key($job->payload(), $input) === $input, 'Stored job differs from Laravel event');
        if ($name === 'horizon-id-zstd') {
            check(array_pop($migrated) === $id, 'Missing migration event');
        }
        $job->delete();
    }
    check($object->calls === 1, 'Hook metadata serialized more than once');
    $hook = [];

    // A worker can still drain pre-upgrade members and their original bytes.
    $old = bin2hex(random_bytes(16));
    $input['id'] = $input['uuid'] = (string) \Illuminate\Support\Str::uuid();
    (new \IdQueue\Store($redis, $key))->push($old, (new Codec('none'))->encode($input), 1, null);
    $job = $queue->pop();
    check($job->member === $old && $job->attempts() === 2, 'Unable to reserve a hex member');
    $job->delete();
    drained($queue, $redis, $key);

    try {
        $queue->push(new CompressionProbe(str_repeat("\xff", 4096)));
        throw new RuntimeException('Invalid UTF-8 was accepted');
    } catch (\Illuminate\Queue\InvalidPayloadException $error) {
        check($error->value['data']['commandName'] === CompressionProbe::class, 'Invalid payload context lost');
    }
    drained($queue, $redis, $key);
}

// Horizon events still expose the ordinary prepared JSON after compression.
final class TaggedProbe extends CompressionProbe
{
    public static int $tagCalls = 0;

    public function tags(): array
    {
        self::$tagCalls++;

        return ['équipe:42'];
    }
}

$prepared = [];
$expectedTags = ['hook:1', 'équipe:42'];
$app['events']->listen([
    \Laravel\Horizon\Events\JobPending::class,
    \Laravel\Horizon\Events\JobPushed::class,
], function ($event) use (&$prepared, &$expectedTags) {
    $body = $event->payload;
    check(json_encode($body->decoded) === $body->value, 'Prepared Horizon JSON missing or changed');
    check($body->tags() === $expectedTags, 'Prepared tags were lost or reordered');
    if ($event instanceof \Laravel\Horizon\Events\JobPushed) {
        check($body::class === \Laravel\Horizon\JobPayload::class, 'Internal payload escaped the producer');
        $copy = clone $body;
        $copy->set(['custom' => true]);
        check(payload($copy->value)['custom'] === true, 'Listeners cannot modify their Horizon payload');
    }
    $prepared[] = $body;
});

$queue = $manager->connection('horizon-id-zstd');
$hook = ['tags' => ['hook:1']];
config(['horizon.silenced_tags' => ['équipe:42']]);
$queue->push(new TaggedProbe(str_repeat("catalog/\0", 2048)));
check(TaggedProbe::$tagCalls === 1 && count($prepared) === 2, 'Tag extraction or event dispatch repeated');
check($prepared[0]->isSilenced() && $prepared[0]->value === $prepared[1]->value, 'Wrong silencing or event mismatch');
$raw = $queue->pop();
$raw->delete();
$queue->pushRaw($raw->getRawBody());
check(TaggedProbe::$tagCalls === 1 && count($prepared) === 4, 'Raw retry repeated tag extraction');
check(! $prepared[2]->isSilenced() && $prepared[2]->value === $prepared[3]->value, 'Raw retry event mismatch');
$queue->pop()->delete();
drained($queue, $redis, $queue->getQueue(null));

// Both eager events must match a fresh Horizon encode byte for byte. An
// ASCII command can acquire Unicode tags, and hooks can replace existing keys.
$ascii = str_repeat("item/\"quoted\"\\\0\n", 1024);
foreach ([
    [new TaggedProbe($ascii), ['extra' => 'ascii']],
    [new EncryptedProbe($ascii), []],
    [new TaggedProbe(str_repeat("café/😀", 1024)), []],
    [new TaggedProbe($ascii), ['type' => 'hook', 'silenced' => false, 'pushedAt' => 'stale']],
    [new TaggedProbe($ascii), [42 => 'numeric']],
] as [$probe, $hook]) {
    $prepared = [];
    $expectedTags = $probe instanceof TaggedProbe ? ['équipe:42'] : [];
    $id = $queue->push($probe);
    check(count($prepared) === 2 && $prepared[0]->value === $prepared[1]->value, 'Eager events disagree');
    $record = payload($prepared[0]->value);
    check($record['type'] === 'job' && $record['pushedAt'] !== 'stale' && $record['id'] === $id,
        'Horizon metadata did not replace hook values');
    $job = $queue->pop();
    check($job->payload() === $record, 'Prepared event and stored job differ');
    $job->delete();
}

// The deferred callback retains only the original framework JSON. Read a
// noncanonical raw retry as well, without carrying its whitespace into events.
$hook = $prepared = [];
config([
    'database.connections.deferred' => ['driver' => 'sqlite', 'database' => ':memory:'],
    'queue.connections.deferred' => ['after_commit' => true] + config('queue.connections.horizon-id-zstd'),
]);
$db = app('db')->connection('deferred');
$deferred = $manager->connection('deferred');
$db->beginTransaction();
$deferred->push(new TaggedProbe($ascii));
check(! $prepared && $deferred->size() === 0, 'Deferred events ran before commit');
$db->commit();
check(count($prepared) === 2, 'Deferred enqueue did not emit both events');
$raw = $deferred->pop();
$raw->delete();
$deferred->pushRaw("  ".$raw->getRawBody()."\n");
check(count($prepared) === 4, 'Missing raw retry events');
$deferred->pop()->delete();
drained($deferred, $redis, $deferred->getQueue(null));

echo "PASS $checks checks\n";
