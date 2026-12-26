<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Stopwatch;

use function Orchestra\Testbench\container;

function check(bool $ok, string $why): void
{
    if (! $ok) {
        throw new RuntimeException($why);
    }
}

function scripts(Redis $meter): array
{
    preg_match_all('/^cmdstat_(evalsha|eval):calls=(\d+),/m', $meter->rawCommand('INFO', 'commandstats'), $matches);
    $counts = array_combine($matches[1], $matches[2]);

    return [(int) ($counts['evalsha'] ?? 0), (int) ($counts['eval'] ?? 0)];
}

$client = getenv('REDIS_CLIENT');
check(in_array($client, ['phpredis', 'predis'], true) && getenv('REDIS_PORT') === '16382' && isset($argv[1]),
    'Pass the Horizon checkout and use disposable Redis on port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class AckProbe implements ShouldBeEncrypted
{
    public static int $failures = 0;

    public function __construct(public array $labels = []) {}

    public function tags(): array
    {
        return $this->labels;
    }

    public function handle(): void {}

    public function failed(Throwable $error): void
    {
        self::$failures++;
    }
}

$prefix = 'ack_'.bin2hex(random_bytes(10));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_DB' => '0', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $options = config("database.redis.$name");
    check($options['host'] === '127.0.0.1' && (int) $options['port'] === 16382 && empty($options['url'])
        && (int) $options['database'] === 0, 'Unsafe Redis target');
}
check(config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:"
    && config('database.redis.client') === $client, 'Unexpected Redis settings');
$inline = in_array('--inline', $argv, true);
config([
    'id-queue.dashboard' => true, 'id-queue.inline_ack' => true, 'id-queue.inline_metrics' => $inline,
    'queue.connections.ack' => [
        'driver' => 'horizon-id', 'queue' => 'ack', 'connection' => 'default', 'retry_after' => 60,
        'compress_encrypted' => true, 'pack_encrypted' => true, 'compact_metadata' => true, 'mirror_bodies' => true,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$queue = app('queue')->connection('ack');
$redis = $queue->getConnection();
$key = $queue->getQueue(null);
$dashboard = app('redis')->connection('horizon');
$metrics = app(MetricsRepository::class);
$watch = app(Stopwatch::class);
$tags = app(TagRepository::class);
$events = app('events');
$done = 0;
$counts = static function (int $expected) use ($metrics): void {
    check($metrics->throughputForJob(AckProbe::class) === $expected && $metrics->throughputForQueue('ack') === $expected,
        "Expected $expected job and queue completions");
    check($metrics->runtimeForJob(AckProbe::class) === $metrics->runtimeForQueue('ack'), 'Timer samples diverged');
};
$completed = static function ($job, bool $monitored = false) use (
    $queue, $redis, $key, $dashboard, $counts, $watch, &$done
): void {
    $id = $job->getJobId();
    check($job->acknowledged && $queue->size() === 0 && ! isset($watch->timers[$id]), 'ACK or timer cleanup failed');
    foreach (['leases', 'bodies', 'mirror', 'attempts'] as $field) {
        check(! $redis->hexists("$key:$field", $job->member), "Retained $field entry after ACK");
    }
    check($dashboard->hget($id, 'status') === 'completed' && (int) $dashboard->hget($id, 'iq_attempts') === $job->attempts()
        && ! is_numeric($dashboard->zscore('pending_jobs', $id)) && is_numeric($dashboard->zscore('completed_jobs', $id))
        && is_numeric($dashboard->zscore('monitored_jobs', $id)) === $monitored && $dashboard->ttl($id) > 0,
        'Incorrect completion record or indexes');
    $counts(++$done);
};

// INFO counts all clients. Take snapshots around delete alone on the isolated server.
$meter = new Redis;
check($meter->connect('127.0.0.1', 16382), 'Missing local command meter');
foreach (['warm', 'tagless', 'unmonitored', 'monitored'] as $case) {
    if ($case === 'monitored') {
        $tags->monitor('ack:watch');
    }
    $id = $queue->push(new AckProbe(in_array($case, ['warm', 'tagless'], true) ? [] : ['ack:watch']));
    $job = $queue->pop();
    check($job->getJobId() === $id && isset($watch->timers[$id]), 'Missing reservation or timer');
    [$sha, $eval] = scripts($meter);
    $job->delete();
    if ($case !== 'warm') {
        check(scripts($meter) === [$sha + ($inline ? 1 : 2), $eval], "Unexpected warm script count for $case");
    }
    $completed($job, $case === 'monitored');
    $job->delete();
    $counts($done);
}

// A later observer sees the same state as it would after separate writes.
$seen = [];
$events->listen(JobDeleted::class, static function (JobDeleted $event) use (&$seen, $dashboard, $queue, $metrics, &$done) {
    $id = $event->payload->id();
    check($event->job->acknowledged && $queue->size() === 0 && $event->job->getJobId() === $id,
        'Observer ran before ACK or on a stale lease');
    if (! $event->job->hasFailed()) {
        check($dashboard->hget($id, 'status') === 'completed' && $metrics->throughputForQueue('ack') === $done + 1,
            'Observer ran before completion or counted twice');
    }
    $seen[] = $id;
});

$id = $queue->push(new AckProbe);
$released = $queue->pop();
$released->release(0);
check(! $released->acknowledged && ! isset($watch->timers[$id]) && ! $seen, 'Release completed a job');
$old = $queue->pop();
Carbon::setTestNow(Carbon::now()->addSeconds(65));
try {
    $live = $queue->pop();
} finally {
    Carbon::setTestNow();
}
check($live->getJobId() === $id && $live->attempts() === 3, 'Expected redelivery after release and expiry');
$timer = $watch->timers[$id];
$old->delete();
check(! $old->acknowledged && ! $seen && ($watch->timers[$id] ?? null) === $timer
    && $redis->hget("$key:leases", $live->member) === $live->token && $dashboard->hget($id, 'status') === 'reserved',
    'Stale ACK changed the new reservation');
$counts($done);
$live->fire();
$completed($live);
check($seen === [$id], 'Missing or duplicate deletion event');

foreach ([[], ['ack:watch']] as $labels) {
    $id = $queue->push(new AckProbe($labels));
    $job = $queue->pop();
    $dashboard->expire($id, 0);
    $job->fire();
    $completed($job, $labels !== []);
    $record = app(JobRepository::class)->getJobs([$id])->sole();
    $payload = json_decode($record->payload, true, flags: JSON_THROW_ON_ERROR);
    check($payload['tags'] === $labels && app('encrypter')->decrypt($payload['data']['command']) === serialize(new AckProbe($labels)),
        'Expired history was not rebuilt with the original command');
}

$id = $queue->push(new AckProbe);
$job = $queue->pop();
$job->fail(new RuntimeException('Expected failure'));
check($job->acknowledged && $job->hasFailed() && ! isset($watch->timers[$id]) && AckProbe::$failures === 1
    && $dashboard->hget($id, 'status') === 'failed' && ! is_numeric($dashboard->zscore('completed_jobs', $id)),
    'Failed job was completed or lost its failure hook');
$counts($done);

// Deferring the event must also defer Horizon's history and counters.
$id = $queue->push(new AckProbe);
$job = $queue->pop();
$events->defer(static function () use ($job, $dashboard, $id, $counts, $done, &$seen) {
    $job->delete();
    check($job->acknowledged && ! in_array($id, $seen, true) && $dashboard->hget($id, 'status') === 'reserved',
        'Horizon ran inside a deferred event');
    $counts($done);
}, [JobDeleted::class]);
$completed($job);
check(end($seen) === $id, 'Deferred observer did not run');

// A listener ahead of Horizon must still see the reserved record after the queue ACK.
$listeners = $events->getRawListeners()[JobDeleted::class];
$events->forget(JobDeleted::class);
$early = false;
$events->listen(JobDeleted::class, static function (JobDeleted $event) use ($dashboard, &$early) {
    check($event->job->acknowledged && $dashboard->hget($event->payload->id(), 'status') === 'reserved',
        'Completion ran before an earlier observer');
    $early = true;
});
foreach ($listeners as $listener) {
    $events->listen(JobDeleted::class, $listener);
}
$queue->push(new AckProbe);
$job = $queue->pop();
$job->delete();
$completed($job);
check($early, 'Skipped an earlier listener');

$events->forget(JobDeleted::class);
foreach ($listeners as $listener) {
    $events->listen(JobDeleted::class, $listener);
}

// Preflight the queue keys before removing anything. A malformed mirror
// cannot turn a failed ACK into a completed or unreserved job.
$id = $queue->push(new AckProbe);
$job = $queue->pop();
$redis->rename("$key:mirror", "$key:backup");
$redis->set("$key:mirror", 'wrong type');
try {
    $job->delete();
    throw new LogicException('Expected an invalid mirror to reject the ACK');
} catch (Throwable $error) {
    check(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
} finally {
    $redis->rename("$key:backup", "$key:mirror");
}
check(! $job->acknowledged && $redis->hget("$key:leases", $job->member) === $job->token
    && $redis->hexists("$key:bodies", $job->member) && $queue->size() === 1
    && ! in_array($id, $seen, true) && $dashboard->hget($id, 'status') === 'reserved',
    'A failed ACK removed the lease or wrote history');
$counts($done);
$job->delete();
$completed($job);

// A wrapped completion listener must see the original reservation even
// though it keeps the stock class name in the dispatcher.
$mark = \Laravel\Horizon\Listeners\MarkJobAsComplete::class;
$app->extend($mark, static fn ($listener) => new class($listener, $dashboard) {
    public function __construct(private object $listener, private object $dashboard) {}

    public function handle(JobDeleted $event): void
    {
        check($event->job->acknowledged && $this->dashboard->hget($event->payload->id(), 'status') === 'reserved',
            'Completion bypassed a wrapped listener');
        $this->listener->handle($event);
    }
});
try {
    $queue->push(new AckProbe);
    $job = $queue->pop();
    $job->delete();
    $completed($job);
} finally {
    $app->forgetExtenders($mark);
}

// A dashboard command can fail after the lease and part of the history
// are already gone. Never retry the ACK, the listener or a metric increment.
foreach ($inline ? ['tag', 'metric'] : ['tag'] as $bad) {
    $id = $queue->push(new AckProbe(['ack:watch']));
    $job = $queue->pop();
    $field = $bad === 'tag' ? 'monitored_jobs' : 'job:'.AckProbe::class;
    $dashboard->del($field);
    $dashboard->set($field, 'wrong type');
    [$sha, $eval] = scripts($meter);
    try {
        $job->delete();
        throw new LogicException("Expected completion error for $bad");
    } catch (RuntimeException $e) {
        check(str_contains($e->getMessage(), 'Queue acknowledged') && str_contains($e->getMessage(), 'WRONGTYPE'),
            'Lost the Redis error after ACK: '.$e->getMessage());
    }
    check(scripts($meter) === [$sha + 1, $eval], 'Retried a partial script');
    check($job->acknowledged && ! isset($watch->timers[$id]) && $queue->size() === 0
        && ! $redis->hexists("$key:bodies", $job->member) && ! in_array($id, $seen, true)
        && $dashboard->hget($id, 'status') === 'completed' && $dashboard->ttl($id) > 0
        && $metrics->throughputForQueue('ack') === $done + (int) ($bad === 'metric'),
        "Lost acknowledgement or replayed a partial $bad write");
    // queue->size() uses its own script, so measure the repeat delete alone.
    $before = scripts($meter);
    $job->delete();
    check(scripts($meter) === $before, 'Retried an acknowledged job');
    $dashboard->del($field);
}

// Losing the shared marker before ACK may split the writes but can never
// turn an already finished job into another lease removal.
$events->forget(JobDeleted::class);
foreach (array_slice($listeners, 0, 2) as $listener) {
    $events->listen(JobDeleted::class, $listener);
}
$proofs = $meter->keys("$prefix:h:idq:inline:*");
check(count($proofs) === 1 && $meter->ttl($proofs[0]) > 0, 'Missing standalone ACK proof');
$meter->del($proofs[0]);
$id = $queue->push(new AckProbe);
$job = $queue->pop();
$before = $metrics->throughputForQueue('ack');
[$sha, $eval] = scripts($meter);
$job->delete();
[$after] = scripts($meter);
check($after === $sha + ($inline ? 3 : 4) && $job->acknowledged && $queue->size() === 0
    && $dashboard->hget($id, 'status') === 'completed' && $metrics->throughputForQueue('ack') === $before + 1,
    'Lost proof did not fall back to one ordinary completion');

echo "PASS $client inline ACK, leases, observers, recovery and ".($inline ? 'inline' : 'separate')." metrics\n";
