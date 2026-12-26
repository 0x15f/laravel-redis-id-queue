<?php

declare(strict_types=1);

use IdQueue\Codec;
use IdQueue\Metadata;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Queue\Queue;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Events\JobPending;
use Laravel\Horizon\Events\JobPushed;
use Laravel\Horizon\Listeners\StoreJob;
use Laravel\Horizon\Listeners\StoreMonitoredTags;
use Laravel\Horizon\Stopwatch;

use function Orchestra\Testbench\container;

function check(bool $ok, string $why): void
{
    if (! $ok) {
        throw new RuntimeException($why);
    }
}

// Use the isolated suite server exclusively. INFO counts all clients.
function scripts(Redis $meter, bool $withTags = false): array
{
    $info = $meter->rawCommand('INFO', 'commandstats');
    preg_match_all('/^cmdstat_(evalsha|eval|scard|smembers|sismember):calls=(\d+),/m', $info, $matches);
    $counts = array_combine($matches[1], $matches[2]);
    $calls = [(int) ($counts['evalsha'] ?? 0), (int) ($counts['eval'] ?? 0)];

    return $withTags ? [...$calls, (int) ($counts['scard'] ?? 0), (int) ($counts['smembers'] ?? 0),
        (int) ($counts['sismember'] ?? 0)] : $calls;
}

check(getenv('REDIS_PORT') === '16382' && isset($argv[1]), 'Use disposable Redis and pass the Horizon checkout');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class PublishProbe
{
    public static array $runs = [];

    public function __construct(public string $value, private array $labels = []) {}

    public function tags(): array
    {
        return $this->labels;
    }

    public function handle(): void
    {
        self::$runs[] = $this->value;
    }
}

final class SecretPublishProbe extends PublishProbe implements ShouldBeEncrypted {}

$prefix = 'publish_'.bin2hex(random_bytes(10));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_DB' => '0', 'REDIS_CACHE_DB' => '1',
    'REDIS_PREFIX' => "$prefix:queue:", 'HORIZON_PREFIX' => "$prefix:dashboard:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'CACHE_STORE' => 'array', 'QUEUE_CONNECTION' => 'redis',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default' => 0, 'horizon' => 0, 'cache' => 1] as $name => $db) {
    $options = config("database.redis.$name");
    check($options['host'] === '127.0.0.1' && (int) $options['port'] === 16382
        && (int) $options['database'] === $db && empty($options['url']), "Unsafe Redis target $name");
}
check(config('database.redis.options.prefix') === "$prefix:queue:"
    && config('database.redis.horizon.options.prefix') === "$prefix:dashboard:", 'Unexpected prefixes');
$base = ['driver' => 'horizon-id', 'connection' => 'default', 'codec' => 'zstd', 'compress_encrypted' => true];
config([
    'id-queue.dashboard' => true, 'id-queue.inline_push' => true,
    'database.connections.probe' => ['driver' => 'sqlite', 'database' => ':memory:'],
    'queue.connections.deferred' => ['queue' => 'deferred', 'after_commit' => true, 'lazy_dispatch' => true] + $base,
    'queue.connections.eager' => ['queue' => 'eager'] + $base,
    'queue.connections.lazy' => [
        'queue' => 'lazy', 'lazy_events' => true, 'compact_metadata' => true, 'pack_encrypted' => true,
        'mirror_bodies' => true, 'sparse_attempts' => true, 'notify' => false,
    ] + $base,
    'queue.connections.separate' => ['queue' => 'separate', 'connection' => 'cache'] + $base,
    'queue.connections.oversized' => ['queue' => 'oversized', 'codec' => 'none'] + $base,
    'queue.connections.receipts' => ['queue' => 'receipts', 'dashboard_receipts' => true] + $base,
]);
$app->register(\IdQueue\ServiceProvider::class);
$meter = new Redis;
check($meter->connect('127.0.0.1', 16382), 'Missing local command meter');
$dashboard = app('redis')->connection('horizon');
$metrics = app(MetricsRepository::class);
$tags = app(TagRepository::class);
$watch = app(Stopwatch::class);
$tags->monitor('publish:watch');
$pushed = [];
$app['events']->listen(JobPushed::class, static function (JobPushed $event) use (&$pushed, $dashboard, &$lastPushed) {
    $id = $event->payload->id();
    $q = app('queue')->connection($event->connectionName);
    $r = $q->getConnection();
    $key = $q->getQueue($event->queue);
    check($dashboard->hget($id, 'status') === 'pending'
        && $r->llen($key) + $r->zcard("$key:delayed") === 1, 'JobPushed ran before both writes');
    $pushed[] = $id;
    $lastPushed = $event;
});

// Warm both the push and the first monitored-tag lookup before measuring.
foreach (['eager', 'lazy'] as $name) {
    $queue = app('queue')->connection($name);
    $r = $queue->getConnection();
    $key = $queue->getQueue(null);
    $lazy = $name === 'lazy';
    $jobs = [new PublishProbe('warm', ['publish:watch']), new PublishProbe('untagged'),
        new SecretPublishProbe("small\0secret", ['publish:other']),
        new SecretPublishProbe(str_repeat("item\0\xff", 8192), ['publish:watch'])];
    foreach ($jobs as $i => $probe) {
        [$sha, $eval] = scripts($meter);
        $id = $queue->push($probe);
        if ($i > 0) {
            check(scripts($meter) === [$sha + 1, $eval], "Expected one warm script for $name job $i");
        }
        $member = $r->lindex($key, 0);
        $frame = $r->hget("$key:bodies", $member);
        check(end($pushed) === $id && $dashboard->hget($id, 'payload') === $frame
            && $dashboard->ttl($id) > 0 && is_numeric($dashboard->zscore('recent_jobs', $id))
            && is_numeric($dashboard->zscore('pending_jobs', $id)), 'Pending history differs from queue');
        check((bool) $r->hexists("$key:attempts", $member) === ! $lazy && (int) $r->llen("$key:notify") === (int) ! $lazy,
            'Unexpected initial counter or wake-up');
        check(($r->hget("$key:mirror", $member) === $frame) === $lazy, 'Incorrect mirror');
        $payload = (new Codec('none'))->decode($frame);
        if ($lazy && Metadata::layout($payload) !== null) {
            check(ord($frame[2]) === 4, 'Expected IQ4 for a supported metadata layout');
        }
        if ($probe instanceof ShouldBeEncrypted) {
            check(! str_contains($frame, $probe->value)
                && app('encrypter')->decrypt($payload['data']['command']) === serialize($probe), 'Changed encrypted command');
        }
        $job = $queue->pop();
        check($job->getJobId() === $id && $job->attempts() === 1 && isset($watch->timers[$id]), 'Reservation mismatch');
        $raw = $job->getRawBody();
        $job->fire();
        check($job->acknowledged && ! isset($watch->timers[$id]) && $queue->size() === 0
            && ! $r->hlen("$key:mirror") && end(PublishProbe::$runs) === $probe->value, 'Incomplete delivery');
        $watched = in_array('publish:watch', $probe->tags(), true);
        check(in_array($id, $tags->jobs('publish:watch'), true) === $watched
            && is_numeric($dashboard->zscore('monitored_jobs', $id)) === $watched
            && $dashboard->hget($id, 'status') === 'completed' && ! is_numeric($dashboard->zscore('pending_jobs', $id)),
            'Wrong history or monitoring indexes');
        check($metrics->throughputForQueue($name) === $i + 1, 'Incorrect throughput');
    }
}
check(count(PublishProbe::$runs) === 8 && count($pushed) === 8 && $metrics->throughputForJob(SecretPublishProbe::class) === 4,
    'Duplicate or missing events');

// An empty set no longer needs membership checks, even on the first push
// after another client removes the last tag.
$tags->stopMonitoring('publish:watch');
$queue = app('queue')->connection('lazy');
foreach (['immediate', 'untagged', 'delayed'] as $case) {
    [$sha, $eval, $card, $members, $checks] = scripts($meter, true);
    $id = match ($case) {
        'untagged' => $queue->push(new PublishProbe('plain')),
        'immediate' => $queue->push(new PublishProbe('tagged', ['publish:quiet'])),
        'delayed' => $queue->later(0, new SecretPublishProbe(str_repeat('invoice', 4096), ['publish:late'])),
    };
    check(scripts($meter, true) === [$sha + 1, $eval, $card + (int) ($case !== 'untagged'), $members, $checks],
        "Unexpected monitoring commands for $case push");
    if ($case === 'delayed') {
        check($lastPushed->payload->id() === $id && ! $tags->jobs('publish:late'), 'Unexpected tag before monitoring');
        $tags->monitor('publish:late');
        $app['events']->dispatch($lastPushed);
        check($tags->jobs('publish:late') === [$id], 'Redispatch reused an empty monitoring result');
    }
    $queue->pop()->fire();
    check(is_numeric($dashboard->zscore('monitored_jobs', $id)) === ($case === 'delayed'),
        'Completion missed the monitoring change');
}
$tags->stopMonitoring('publish:late');

// JobPushed can run later than the push, or after another listener starts monitoring.
$events = $app['events'];
$id = $events->defer(static function () use ($queue, $tags) {
    $id = $queue->push(new PublishProbe('deferred', ['publish:deferred']));
    $tags->monitor('publish:deferred');

    return $id;
}, [JobPushed::class]);
check($tags->jobs('publish:deferred') === [$id], 'Deferred listener reused a stale monitoring result');
$queue->pop()->fire();
$tags->stopMonitoring('publish:deferred');
$listeners = $events->getRawListeners()[JobPushed::class];
$events->forget(JobPushed::class);
$events->listen(JobPushed::class, static fn () => $tags->monitor('publish:early'));
foreach ($listeners as $listener) {
    $events->listen(JobPushed::class, $listener);
}
$id = $queue->push(new PublishProbe('preceding listener', ['publish:early']));
check($tags->jobs('publish:early') === [$id], 'Earlier listener change was ignored');
$queue->pop()->fire();
$events->forget(JobPushed::class);
foreach ($listeners as $listener) {
    $events->listen(JobPushed::class, $listener);
}
$tags->stopMonitoring('publish:early');

// An extender keeps the original listener name in the dispatcher, but its
// own work must be visible before the wrapped listener reads the set.
$app->extend(StoreMonitoredTags::class, static function ($listener) use ($tags) {
    return new class($listener, $tags) {
        public function __construct(private StoreMonitoredTags $listener, private TagRepository $tags) {}

        public function handle(JobPushed $event): void
        {
            $this->tags->monitor('publish:wrapped');
            $this->listener->handle($event);
        }
    };
});
try {
    $id = $queue->push(new PublishProbe('wrapped', ['publish:wrapped']));
    check($tags->jobs('publish:wrapped') === [$id], 'Wrapped listener skipped the monitoring lookup');
    $queue->pop()->fire();
} finally {
    $app->forgetExtenders(StoreMonitoredTags::class);
    $tags->stopMonitoring('publish:wrapped');
}

// The last successful probe was empty. The next published job must still
// reach a tag enabled by a different client before this push.
$meter->sadd("$prefix:dashboard:monitoring", 'publish:new');
[$sha, $eval, $card, $members, $checks] = scripts($meter, true);
$id = $queue->push(new PublishProbe('newly monitored', ['publish:new']));
check(scripts($meter, true) === [$sha + 1, $eval, $card + 1, $members + 1, $checks],
    'First populated probe must let Horizon read the set');
check($tags->jobs('publish:new') === [$id], 'Monitoring activation lost after an empty probe');
$queue->pop()->fire();

// Discard a positive match if delivery was deferred. A later redispatch
// must also check the live set instead of keeping any of the original bits.
$id = $events->defer(static function () use ($queue, $tags) {
    $id = $queue->push(new PublishProbe('changed while deferred', ['publish:new', 'publish:later']));
    $tags->stopMonitoring('publish:new');
    $tags->monitor('publish:later');

    return $id;
}, [JobPushed::class]);
check(! in_array($id, $tags->jobs('publish:new'), true) && $tags->jobs('publish:later') === [$id],
    'Deferred listener applied an earlier positive match');
$tags->stopMonitoring('publish:later');
$tags->monitor('publish:new');
$events->dispatch($lastPushed);
check(in_array($id, $tags->jobs('publish:new'), true), 'Redispatch missed a new match');
$queue->pop()->fire();

// Redis must evaluate every position, including duplicate values added by
// a payload hook. A later JobPushed observer must already see all matches.
$indexed = [];
$app['events']->listen(JobPushed::class, static function (JobPushed $event) use ($tags, &$indexed) {
    foreach ($indexed as $tag => $expected) {
        check(in_array($event->payload->id(), $tags->jobs($tag), true) === $expected, "Wrong push index for $tag");
    }
});
$tags->monitor('publish:extra');
Queue::createPayloadUsing(static fn () => ['tags' => ['hook' => 'publish:new']]);
try {
    $indexed = ['publish:new' => true, 'publish:miss' => false, 'publish:extra' => true];
    $labels = ['first' => 'publish:miss', 'second' => 'publish:new', 'last' => 'publish:extra'];
    [$sha, $eval, $card, $members, $checks] = scripts($meter, true);
    $id = $queue->later(0, new SecretPublishProbe('partial', $labels));
    check(scripts($meter, true) === [$sha + 1, $eval, $card + 1, $members, $checks + 4],
        'Warmed delayed push did not check each tag inside the script');
    check($lastPushed->payload->tags() === ['hook' => 'publish:new'] + $labels, 'Changed duplicate or keyed tags');
    $queue->pop()->fire();
} finally {
    Queue::createPayloadUsing(null);
}

// Keep the set populated while changing which tags match. Check the
// highest supported position and the ordinary lookup beyond the limit.
$tags->stopMonitoring('publish:extra');
$labels = array_map(static fn ($i) => "publish:item-$i", range(1, 15));
$labels[] = 'publish:extra';
foreach (['miss', 'last', 'too many', 'too long', 'too many bytes'] as $case) {
    if ($case === 'last') {
        $meter->sadd("$prefix:dashboard:monitoring", 'publish:extra');
    }
    $indexed = ['publish:extra' => $case !== 'miss', 'publish:item-1' => false];
    $input = match ($case) {
        'too many' => [...$labels, 'publish:tail'],
        'too long' => [str_repeat('x', 257), 'publish:extra'],
        'too many bytes' => [str_repeat('x', 256), str_repeat('y', 256), 'publish:extra'],
        default => $labels,
    };
    [$sha, $eval, $card, $members, $checks] = scripts($meter, true);
    $id = $queue->push(new PublishProbe($case, $input));
    if ($case === 'miss' || $case === 'last') {
        check(scripts($meter, true) === [$sha + 1, $eval, $card + 1, $members, $checks + 16],
            "Expected sixteen inline checks for $case");
    } else {
        [$nextSha, $nextEval, , $nextMembers, $nextChecks] = scripts($meter, true);
        check([$nextSha, $nextEval, $nextMembers, $nextChecks] === [$sha + 1, $eval, $members + 1, $checks],
            "Expected the ordinary tag lookup for $case");
    }
    $queue->pop()->fire();
    check(is_numeric($dashboard->zscore('monitored_jobs', $id)) === ($case !== 'miss'), "Wrong completion for $case");
}
$indexed = [];
$tags->stopMonitoring('publish:extra');
$tags->stopMonitoring('publish:new');
$tags->monitor('publish:watch');

// Even later(0) enters the sorted set. Check absolute scores against the
// producer clock and reserve on the exact second the job becomes eligible.
$now = Carbon::now()->startOfSecond();
try {
    foreach ([
        [0, 0, 'eager'], [17, 17, 'lazy'],
        [new DateTime('@'.($now->timestamp + 29)), 29, 'eager'],
        [new DateInterval('PT41S'), 41, 'lazy'],
        [$now->copy()->addSeconds(13), 13, 'eager'],
        [new DateTimeImmutable('@0'), 0, 'eager'],
    ] as [$delay, $seconds, $name]) {
        Carbon::setTestNow($now);
        $q = app('queue')->connection($name);
        $r = $q->getConnection();
        $key = $q->getQueue(null);
        $probe = $name === 'lazy'
            ? new SecretPublishProbe(str_repeat("delayed-$seconds\0\xff", 2048))
            : new PublishProbe("delayed-$seconds");
        [$sha, $eval] = scripts($meter);
        $id = $q->later($delay, $probe);
        check(scripts($meter) === [$sha + 1, $eval], "Expected one warm script for later($seconds)");
        $members = $r->zrange("$key:delayed", 0, -1);
        $score = $delay instanceof DateTimeInterface ? $delay->getTimestamp() : $now->timestamp + $seconds;
        check(count($members) === 1 && (int) $r->zscore("$key:delayed", $members[0]) === $score
            && ! $r->llen($key) && ! $r->llen("$key:notify"), 'Incorrect schedule or premature wake-up');
        $frame = $r->hget("$key:bodies", $members[0]);
        check(end($pushed) === $id && $dashboard->hget($id, 'payload') === $frame
            && (new Codec('none'))->decode($frame)['delay'] === $seconds, 'Wrong delayed history or payload delay');
        if ($seconds) {
            Carbon::setTestNow($now->copy()->addSeconds($seconds - 1));
            check($q->pop() === null && $dashboard->hget($id, 'status') === 'pending', 'Early reservation');
        }
        Carbon::setTestNow($now->copy()->addSeconds($seconds));
        $job = $q->pop();
        check($job && $job->getJobId() === $id && $job->attempts() === 1, 'Missing or retried delayed job');
        $job->fire();
        check($job->acknowledged && end(PublishProbe::$runs) === $probe->value && ! $q->size()
            && ! $r->hlen("$key:bodies") && ! $r->hlen("$key:mirror") && ! isset($watch->timers[$id])
            && $dashboard->hget($id, 'status') === 'completed', 'Incomplete delayed delivery');
    }

    // Integer delays are relative to publication after commit. DateTime
    // delays keep their original deadline, regardless of transaction length.
    $db = app('db')->connection('probe');
    $q = app('queue')->connection('deferred');
    $r = $q->getConnection();
    $key = $q->getQueue(null);
    foreach ([[null, 0], [30, 42], [$now->copy()->addSeconds(30), 30]] as [$delay, $seconds]) {
        Carbon::setTestNow($now);
        $before = count($pushed);
        $db->beginTransaction();
        $probe = new SecretPublishProbe(str_repeat('after-commit', 2048));
        $q->later($delay ?? 30, $probe);
        check(! $q->size() && count($pushed) === $before && ! $dashboard->zcard('pending_jobs'), 'Early publication');
        if ($delay === null) {
            $db->rollBack();
            check(! $q->size() && count($pushed) === $before && ! $dashboard->zcard('pending_jobs'), 'Rollback leaked a job');
            continue;
        }
        Carbon::setTestNow($now->copy()->addSeconds(12));
        [$sha, $eval] = scripts($meter);
        $db->commit();
        check(scripts($meter) === [$sha + 1, $eval] && count($pushed) === $before + 1, 'Commit used separate writes');
        $members = $r->zrange("$key:delayed", 0, -1);
        check(count($members) === 1 && (int) $r->zscore("$key:delayed", $members[0]) === $now->timestamp + $seconds,
            'Commit changed the deadline');
        Carbon::setTestNow($now->copy()->addSeconds($seconds));
        $job = $q->pop();
        check($job && $job->getJobId() === end($pushed), 'Wrong committed job');
        $job->fire();
        check($job->acknowledged && end(PublishProbe::$runs) === $probe->value && ! $q->size(), 'Commit lost the command');
    }
} finally {
    Carbon::setTestNow();
}

// Each ordinary path warms its own scripts, then writes history and queue separately.
$queue = app('queue')->connection('eager');
$r = $queue->getConnection();
$key = $queue->getQueue(null);
$customTime = new class('@0') extends DateTimeImmutable {};
foreach (['separate', 'receipts', 'oversized', 'custom-time', 'raw'] as $case) {
    $q = in_array($case, ['custom-time', 'raw'], true) ? $queue : app('queue')->connection($case);
    for ($i = 0; $i < 2; $i++) {
        [$sha, $eval] = scripts($meter);
        $id = match ($case) {
            'custom-time' => $q->later($customTime, new PublishProbe($case)),
            'oversized' => $q->push(new PublishProbe(str_repeat('x', 1048576))),
            'raw' => $q->pushRaw($raw),
            default => $q->push(new PublishProbe($case)),
        };
        if ($i) {
            check(scripts($meter) === [$sha + 2, $eval], "Expected separate writes for $case");
        }
        $job = $q->pop();
        $job->fire();
        check($job->acknowledged && $q->size() === 0 && $dashboard->hget($id, 'status') === 'completed', "Lost $case");
    }
}

// extend() need not create a binding. Its code still runs after the stock
// listener and may require history to exist, or veto queue publication.
$app->extend(StoreJob::class, static fn (StoreJob $inner) => new class($inner, $dashboard)
{
    public function __construct(private StoreJob $inner, private object $dashboard) {}

    public function handle(JobPending $event): void
    {
        $this->inner->handle($event);
        check($this->dashboard->hget($event->payload->id(), 'status') === 'pending', 'Decorator missed history');
        throw new RuntimeException('Decorator veto');
    }
});
try {
    $queue->push(new PublishProbe('veto'));
    throw new LogicException('Decorator skipped');
} catch (RuntimeException $error) {
    check($error->getMessage() === 'Decorator veto' && ! $queue->size(), 'Premature publication by decorator');
} finally {
    $app->forgetExtenders(StoreJob::class);
}
// The veto deliberately left one pending entry in the isolated test prefix.
$dashboard->del('pending_jobs');

// The connection names still agree but a pooled connection changed databases.
// The proof must fail before the script writes any history into the queue DB.
$r->select(2);
try {
    $id = $queue->push(new PublishProbe('changed-db'));
    check($meter->select(2) && ! $meter->exists("$prefix:dashboard:$id")
        && $meter->llen("$prefix:queue:$key") === 1,
        'Cross-database history or duplicate enqueue');
    $queue->pop()->fire();
    check($queue->size() === 0 && $dashboard->hget($id, 'status') === 'completed', 'Cross-database fallback failed');
} finally {
    $r->select(0);
    $meter->select(0);
}

// A damaged dashboard index must prevent queue publication.
check(! $dashboard->exists('pending_jobs'), 'Previous jobs stayed pending');
$dashboard->set('pending_jobs', 'wrong-type');
try {
    $queue->push(new PublishProbe('broken-history'));
    throw new LogicException('Expected a dashboard type error');
} catch (Throwable $error) {
    check(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
} finally {
    $dashboard->del('pending_jobs');
}
check(! $queue->size() && ! $r->hlen("$key:bodies"), 'Rejected dashboard write still published a job');

// A rejected write must not replay the job, strand its body or disturb older work.
$survivor = $queue->push(new PublishProbe('survivor'));
$r->set("$key:delayed", 'wrong-type');
try {
    $queue->later(7, new PublishProbe('broken-schedule'));
    throw new LogicException('Expected a schedule type error');
} catch (Throwable $error) {
    check(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
} finally {
    $r->del("$key:delayed");
}
check($r->llen($key) === 1 && $r->hlen("$key:bodies") === 1 && $r->hlen("$key:attempts") === 1,
    'Schedule type error leaked a queue write');
$r->set("$key:mirror", 'wrong-type');
try {
    $queue->push(new PublishProbe('reject'));
    throw new LogicException('Expected a queue type error');
} catch (Throwable $error) {
    check(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
} finally {
    $r->del("$key:mirror");
}
check($r->llen($key) === 1 && $r->hlen("$key:bodies") === 1 && $r->hlen("$key:attempts") === 1, 'Bad write leaked a job');
$job = $queue->pop();
check($job->getJobId() === $survivor, 'Earlier job lost');
$job->fire();

// A missing marker cannot cause an insert on both paths. After the first
// miss, back off to the normal two writes for the remaining marker lifetime.
$proofs = $meter->keys("$prefix:dashboard:idq:inline:*");
check(count($proofs) === 1 && $meter->ttl($proofs[0]) > 0, 'Expected a single expiring marker');
$meter->del($proofs[0]);
for ($i = 0; $i < 2; $i++) {
    [$sha, $eval] = scripts($meter);
    $id = $i ? $queue->push(new PublishProbe('missing-proof')) : $queue->later(0, new PublishProbe('missing-proof'));
    check($r->zcard("$key:delayed") === 1 - $i, 'Proof fallback changed delayed placement');
    if ($i) {
        check(scripts($meter) === [$sha + 2, $eval], 'Did not back off after missing proof');
    }
    check($queue->size() === 1 && $dashboard->hget($id, 'status') === 'pending', 'Incorrect fallback on proof loss');
    $queue->pop()->fire();
}

// A listener registered after warm-up must see the history first and can veto enqueue.
$veto = true;
$pending = [];
$app['events']->listen(JobPending::class, static function (JobPending $event) use ($dashboard, $r, $key, &$veto, &$pending) {
    $id = $event->payload->id();
    check($dashboard->hget($id, 'payload') === $event->payload->frame() && $r->llen($key) === 0 && ! $r->zcard("$key:delayed"),
        'Pending observer saw a premature enqueue or missing history');
    $pending[] = $id;
    if ($veto) {
        throw new RuntimeException('Veto');
    }
});
$before = count($pushed);
foreach ([null, 60] as $delay) {
    try {
        $delay === null ? $queue->push(new PublishProbe('veto')) : $queue->later($delay, new PublishProbe('veto'));
        throw new LogicException('Expected listener failure');
    } catch (RuntimeException $error) {
        check($error->getMessage() === 'Veto', $error->getMessage());
    }
}
check(count($pending) === 2 && count($pushed) === $before && ! $queue->size() && ! $r->hlen("$key:bodies"),
    'Listener failure still published a job');
$veto = false;
$id = $queue->push(new PublishProbe('allowed'));
check(count($pending) === 3 && end($pending) === $id && end($pushed) === $id, 'Missing fallback events');
$queue->pop()->fire();
check(! $queue->size() && end(PublishProbe::$runs) === 'allowed', 'Fallback job failed');
echo 'PASS '.getenv('REDIS_CLIENT')." inline push, queue ownership, observer order and fallbacks\n";
