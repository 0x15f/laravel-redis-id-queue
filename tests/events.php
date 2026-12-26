<?php

declare(strict_types=1);

use IdQueue\DashboardPayload;
use IdQueue\EventJson;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use Illuminate\Queue\InvalidPayloadException;
use Illuminate\Queue\Queue;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Events\JobPending;
use Laravel\Horizon\Events\JobPushed;
use Laravel\Horizon\Events\JobReleased;
use Laravel\Horizon\Events\JobReserved;
use Laravel\Horizon\Events\JobsMigrated;
use Laravel\Horizon\JobPayload;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

verify(getenv('REDIS_PORT') === '16382' && isset($argv[1]), 'Use the disposable Redis fixture');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class EventProbe
{
    public static int $handled = 0;

    public function __construct(public string $text) {}

    public function tags(): array
    {
        return ['équipe:42'];
    }

    public function handle(): void
    {
        verify($this->text === sample(), 'Job command changed');
        self::$handled++;
    }
}

final class SecretEventProbe extends EventProbe implements ShouldBeEncrypted {}

function sample(): string
{
    return str_repeat("é/\\\"\0\n\u{2028}😀", 2048);
}

$data = ['data' => ['command' => sample()], 'ratio' => 1.23456789, 'id' => 'event'];
$flags = JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR;
$safe = str_repeat('aB0+', 4096);
foreach ([$safe, substr($safe, 1), $safe.'==', $safe.'/', $safe.'\\', $safe.'"',
    $safe."\r\n\t\0", $safe.'é', sample(), null, 123] as $value) {
    $payload = ['name' => 'café', 'data' => ['command' => $value, 'name' => 'job'], 'ratio' => 1.5];
    foreach ([$payload, ['hook' => ['command' => '']] + $payload] as $input) {
        verify(EventJson::encode($input) === json_encode($input, $flags), 'Eager command JSON changed');
    }
}
// Strict Base64 decoding still accepts whitespace and slashes. Keep the
// length divisible by four and test both sides of a 64 KiB boundary.
$large = str_repeat($safe, 8);
foreach (['AAAA', 'AA==', 'AAA=', " \t\r\n", "A\nAA", '/AAA', 'A"AA', "A\0AA", "A\\AA", "AéA", "A\xc3AA"] as $bytes) {
    $command = substr_replace($large, $bytes, str_ends_with($bytes, '=') ? -4 : 65535, 4);
    $input = ['data' => ['command' => $command], 'name' => 'café'];
    if (json_encode($input) === false) {
        verify(EventJson::encode($input, false) === false && json_last_error() === JSON_ERROR_UTF8
            && EventJson::capture($input) === null, 'Invalid UTF-8 crossed a chunk boundary');
        continue;
    }
    foreach ([$input, ['hook' => ['command' => '']] + $input] as $payload) {
        verify(EventJson::encode($payload) === json_encode($payload, $flags), 'Large command JSON changed');
        if (PHP_VERSION_ID >= 80400) {
            foreach ([0, $flags] as $options) {
                verify(EventJson::capture($payload, $options)?->value() === json_encode($payload, $options),
                    'Deferred command JSON changed');
            }
        }
    }
}
if (PHP_VERSION_ID >= 80400) {
    $input = ['data' => ['command' => str_repeat('0', 16384)]];
    verify(EventJson::capture($input, JSON_NUMERIC_CHECK)?->value() === json_encode($input, JSON_NUMERIC_CHECK),
        'Numeric conversion was skipped');
}
unset($large, $payload, $command);
$ref = ['command' => &$safe];
$input = ['data' => &$ref];
verify(EventJson::encode($input) === json_encode($input, $flags) && strlen($safe) === 16384,
    'Eager JSON changed referenced data');
try {
    EventJson::encode(['data' => ['command' => $safe."\xff"]]);
    throw new RuntimeException('Invalid UTF-8 command accepted');
} catch (JsonException $error) {
    verify($error->getCode() === JSON_ERROR_UTF8, 'Unexpected encoding error');
}
unset($ref, $input, $safe);
foreach (['short', sample()."\xff"] as $command) {
    $changed = $data;
    $changed['data']['command'] = $command;
    verify(EventJson::capture($changed) === null, 'Ineligible string was deferred');
}
verify(EventJson::capture($data + ['hook' => ['command' => null]]) === null, 'Ambiguous slot accepted');
$command = sample();
$changed = $data;
$changed['data']['command'] = &$command;
verify(EventJson::capture($changed) === null && $command === sample(), 'Changed referenced command');

if (PHP_VERSION_ID >= 80400) {
    foreach ([0, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR] as $flags) {
        $value = json_encode($data, $flags);
        $snapshot = EventJson::capture($data, $flags);
        $old = ini_get('serialize_precision');
        try {
            ini_set('serialize_precision', '3');
            $event = $snapshot->dashboard($data, 'redis', 'orders', 'frame', true);
            verify($event->frame() === 'frame' && $event->rawDispatch && $event->id() === 'event', 'Missing metadata');
            verify((new ReflectionClass($event))->isUninitializedLazyObject($event), 'Metadata loaded JSON');
            $event->decoded['data']['command'] = 'changed';
            verify($event->value === $value, 'Listener changed the original snapshot');
            $copy = clone $snapshot->pushed($data);
            verify($copy->value === $value, 'Cloning changed event JSON');
            $copy->set(['flag' => true]);
            verify(json_decode($copy->value, true)['flag'], 'Listener cannot set metadata');
            $fresh = $snapshot->dashboard($data, 'redis', 'orders');
            verify(unserialize(serialize($fresh))->value === $value, 'Serialization changed snapshot');
            $fresh = $snapshot->pushed($data);
            verify(json_decode(json_encode($fresh), true)['value'] === $value, 'JSON serialization changed snapshot');
            $fresh = $snapshot->pushed($data);
            $fresh->value = 'listener';
            verify($fresh->value === 'listener' && $snapshot->value() === $value, 'Mutable listener state leaked');
        } finally {
            ini_set('serialize_precision', $old);
        }
    }
} else {
    verify(EventJson::capture($data) === null, 'PHP 8.3 must use eager JSON');
}

$prefix = 'events_'.bin2hex(random_bytes(10));
foreach ([
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
    'QUEUE_CONNECTION' => 'redis',
    'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
verify(config('database.redis.default.host') === '127.0.0.1'
    && (int) config('database.redis.default.port') === 16382
    && empty(config('database.redis.default.url'))
    && config('database.redis.options.prefix') === "$prefix:queue:"
    && config('database.redis.horizon.options.prefix') === "$prefix:horizon:", 'Unsafe Redis target');
config([
    'id-queue.dashboard' => true,
    'queue.connections.probe' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'probe', 'retry_after' => 60,
        'pack_encrypted' => true, 'compress_encrypted' => true, 'lazy_events' => true,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$q = app('queue')->connection('probe');
$seen = [];
$app['events']->listen([
    JobPending::class, JobPushed::class, JobReserved::class, JobDeleted::class, JobReleased::class, JobsMigrated::class,
], function ($event) use (&$seen) {
    if ($event->connectionName !== 'probe') {
        return;
    }
    $payload = $event instanceof JobsMigrated ? $event->payloads->sole() : $event->payload;
    $flags = $event instanceof JobPushed || $event instanceof JobPending ? 0 : JSON_UNESCAPED_UNICODE;
    verify($payload::class === ($event instanceof JobPushed ? JobPayload::class : DashboardPayload::class), 'Payload class');
    verify($payload->tags() === ['équipe:42'], 'Listener lost tags');
    if (PHP_VERSION_ID >= 80400) {
        verify((new ReflectionClass($payload))->isUninitializedLazyObject($payload), 'Unexpected eager JSON on '.$event::class);
    }
    $seen[] = [$event::class, $payload, json_encode($payload->decoded, $flags)];
});

$app['events']->listen(JobsMigrated::class, function ($event) {
    $payload = $event->payloads->sole();
    $payload->decoded['data']['command'] = 'edited by listener';
    $payload->decoded['attempts'] = 33;
});
foreach ([EventProbe::class, SecretEventProbe::class] as $type) {
    $seen = [];
    $id = $q->push(new $type(sample()));
    $job = $q->pop();
    $job->release(0);
    $job = $q->pop();
    verify($job->attempts() === 2, 'Attempts lost');
    $job->fire();
    verify(array_column($seen, 0) === [JobPending::class, JobPushed::class, JobReserved::class,
        JobReleased::class, JobsMigrated::class, JobReserved::class, JobDeleted::class], 'Missing lifecycle event');
    foreach ($seen as [$name, $payload, $expected]) {
        verify($payload->value === $expected && $payload->id() === $id, 'Deferred listener saw stale '.$name);
    }
    verify($job->getReservedJob() === $seen[6][2], 'Reserved job snapshot mismatch');
}
verify(EventProbe::$handled === 2 && $q->size() === 0, 'Incomplete delivery');

// Model another worker reserving the migrated job while the listener runs.
$claimed = $next = null;
$app['events']->listen(JobsMigrated::class, function () use ($q, &$claimed, &$next) {
    $claimed = $q->pop();
    $next = $q->push(new EventProbe(sample()));
});
$original = $q->later(0, new SecretEventProbe(sample()));
$actual = $q->pop();
verify($claimed->getJobId() === $original && $actual->getJobId() === $next && $original !== $next,
    'Reused the migration event after another worker claimed its job');
$claimed->fire();
$actual->fire();
verify(EventProbe::$handled === 4 && $q->size() === 0, 'Competing worker lost a job');

// Laravel keeps Unicode literal. Horizon prepares a second JSON string with
// default escaping, even when the same encrypted command appears in both.
Queue::createPayloadUsing(static function () use (&$hook) {
    return $hook;
});
$app['events']->listen([JobQueueing::class, JobPending::class, JobPushed::class, JobQueued::class],
    static function ($event) use (&$dispatch) {
        $dispatch[] = [$event::class, $event->payload];
    });
foreach (['eager' => [false, false], 'lazy' => [true, false], 'producer' => [false, true],
    'both' => [true, true]] as $name => [$lazy, $producer]) {
    config(["queue.connections.$name" => [
        'lazy_events' => $lazy, 'lazy_dispatch' => $producer, 'queue' => $name,
    ] + config('queue.connections.probe')]);
    $queue = app('queue')->connection($name);
    foreach ([[], ['shop' => "café/東京😀\u{2028}"], ['first' => ['command' => ''], 'last' => ['command' => null]],
        ['command' => ''], ['type' => 'hook', 'tags' => ['old']]] as $hook) {
        $dispatch = [];
        $probe = new SecretEventProbe(sample());
        $id = $queue->push($probe);
        verify(array_column($dispatch, 0) === [JobQueueing::class, JobPending::class, JobPushed::class, JobQueued::class],
            'Dispatch event order changed');
        $raw = $dispatch[0][1];
        $laravel = json_decode($raw, true, flags: JSON_THROW_ON_ERROR);
        verify($raw === json_encode($laravel, JSON_UNESCAPED_UNICODE) && $dispatch[3][1] === $raw,
            'Laravel dispatch bytes changed');
        verify($laravel['id'] === $id && array_intersect_key($laravel, $hook) === $hook,
            'Payload hook lost metadata');
        $command = $laravel['data']['command'];
        verify(strlen($command) >= 16384 && app('encrypter')->decrypt($command) === serialize($probe),
            'Large encrypted dispatch changed');
        $pending = $dispatch[1][1];
        $expected = array_merge($laravel, [
            'type' => 'job', 'tags' => array_merge($laravel['tags'] ?? [], $probe->tags()),
            'silenced' => false, 'pushedAt' => $pending->decoded['pushedAt'],
        ]);
        foreach ([$pending, $dispatch[2][1]] as $payload) {
            verify($payload->decoded === $expected && $payload->value === json_encode($expected),
                'Prepared Horizon dispatch bytes changed');
        }
        $queue->pop()->fire();
    }

    // A second command slot can make a splice ambiguous. An object supplied
    // by a hook must still be serialized exactly once, even on fallback.
    $dispatch = [];
    $meta = new class implements JsonSerializable
    {
        public int $calls = 0;

        public function jsonSerialize(): int
        {
            return ++$this->calls;
        }
    };
    $hook = ['command' => '', 'meta' => $meta];
    $queue->push(new SecretEventProbe(sample()));
    verify($meta->calls === 1 && $dispatch[1][1]->decoded['meta'] === 1, 'Hook object was serialized twice');
    $queue->pop()->fire();

    $dispatch = [];
    $hook = ['shop' => "bad\xff"];
    try {
        $queue->push(new SecretEventProbe(sample()));
        throw new RuntimeException('Invalid hook metadata accepted');
    } catch (InvalidPayloadException $error) {
        verify($error->value['shop'] === $hook['shop'] && str_contains($error->getMessage(), 'Error ('.JSON_ERROR_UTF8.')'),
            'Invalid payload error lost its context');
    }
    verify($dispatch === [] && $queue->size() === 0, 'Invalid metadata reached a listener or the queue');
}
// Small scalar jobs can reuse the dispatch array, including Unicode and
// escaped control bytes. References and floats still need a JSON snapshot.
$reference = 'before';
$app['events']->listen(JobQueueing::class, static function () use (&$reference) {
    $reference = 'after';
});
foreach ([EventProbe::class, SecretEventProbe::class] as $type) {
    foreach ([['shop' => '42', 'active' => true, 'region' => null], ['shop' => '東京'],
        ['amount' => 1.0], ['shop' => &$reference], ['type' => 'overwritten']] as $hook) {
        $reference = 'before';
        $dispatch = [];
        $probe = new $type("small/\"\\\n\0");
        $id = $queue->push($probe);
        $raw = $dispatch[0][1];
        verify(strlen($raw) < 4096 && $dispatch[3][1] === $raw, 'Unexpected small dispatch snapshot');
        $laravel = json_decode($raw, true, flags: JSON_THROW_ON_ERROR);
        verify($raw === json_encode($laravel, JSON_UNESCAPED_UNICODE), 'Small Laravel event bytes changed');
        $expected = array_merge($laravel, ['type' => 'job', 'tags' => $probe->tags(), 'silenced' => false,
            'pushedAt' => $dispatch[1][1]->decoded['pushedAt']]);
        foreach ([$dispatch[1][1], $dispatch[2][1]] as $payload) {
            verify($payload->decoded === $expected && $payload->value === json_encode($expected),
                'Small Horizon dispatch bytes or normalized metadata changed');
        }
        $job = $queue->pop();
        $data = $job->payload();
        $command = $data['data']['command'];
        verify($job->getJobId() === $id && ($type === EventProbe::class ? $command : app('encrypter')->decrypt($command))
            === serialize($probe), 'Small job command changed');
        unset($expected['data']['command'], $data['data']['command']);
        verify($data === $expected, 'Stored metadata diverged from the dispatch snapshot');
        $job->delete();
    }
}
Queue::createPayloadUsing(null);
verify(EventProbe::$handled === 28, 'Dispatch probes did not run');
echo 'PASS '.getenv('REDIS_CLIENT')." Horizon event metadata, snapshots, release, migration and delivery\n";
