<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use Illuminate\Queue\InvalidPayloadException;
use Illuminate\Queue\Queue;
use Illuminate\Support\Carbon;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function deferred(object $event): bool
{
    return PHP_VERSION_ID >= 80400 && (new ReflectionClass($event))->isUninitializedLazyObject($event);
}

class DispatchProbe
{
    public static array $handled = [];

    public function __construct(public string $text) {}

    public function handle(): void
    {
        self::$handled[] = $this->text;
    }
}

check(getenv('REDIS_PORT') === '16382' && isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'),
    'Use disposable Redis and pass the Horizon checkout');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class SecretDispatchProbe extends DispatchProbe implements ShouldBeEncrypted {}

$prefix = 'dispatch_'.bin2hex(random_bytes(8));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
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
    $target = config("database.redis.$name");
    check($target['host'] === '127.0.0.1' && (int) $target['port'] === 16382 && empty($target['url']), 'Unsafe Redis target');
}
check(config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:", 'Expected isolated prefixes');
config(['id-queue.dashboard' => true, 'database.connections.probe' => ['driver' => 'sqlite', 'database' => ':memory:']]);
$app->register(\IdQueue\ServiceProvider::class);

$events = [];
$action = null;
$app['events']->listen([JobQueueing::class, JobQueued::class], static function ($event) use (&$events, &$action) {
    $events[] = $event;
    if ($event instanceof JobQueueing && $action) {
        $action($event);
    }
});
$text = str_repeat("é/\\\"\n\0\u{2028}東京😀", 2048);
$hook = [];
Queue::createPayloadUsing(static function () use (&$hook) {
    return $hook;
});

foreach (['redis-id', 'horizon-id'] as $driver) {
    $base = ['driver' => $driver, 'queue' => $driver, 'connection' => 'default',
        'compress_encrypted' => true, 'pack_encrypted' => true, 'lazy_dispatch' => true];
    config(["queue.connections.$driver" => $base]);
    $queue = app('queue')->connection($driver);
    if (in_array(app()->version(), ['12.78.0', '13.48.0'], true)) {
        check($queue->usesLazyDispatch() === (PHP_VERSION_ID >= 80400), 'Unexpected dispatch capability');
    }
    $route = "route-$driver";
    foreach ([DispatchProbe::class, SecretDispatchProbe::class] as $class) {
        $events = DispatchProbe::$handled = [];
        $hook = ['shop' => "café/東京😀\u{2028}"];
        $probe = new $class($text);
        $delay = $probe instanceof ShouldBeEncrypted ? 30 : null;
        $id = $delay === null ? $queue->push($probe, '', $route) : $queue->later($delay, $probe, '', $route);
        check(count($events) === 2 && $events[0]::class === JobQueueing::class && $events[1]::class === JobQueued::class
            && $events[1]->id === $id, 'Unexpected Laravel dispatch events');
        foreach ($events as $event) {
            check($event->connectionName === $driver && $event->queue === $route && $event->job === $probe
                && $event->delay === $delay, 'Wrong Laravel event metadata');
            check(deferred($event) === $queue->usesLazyDispatch(), 'Reading metadata loaded the dispatch payload');
        }
        // Retain both event objects until after the worker has finished.
        $probe->text = 'changed after dispatch';
        if ($delay !== null) {
            check($queue->pop($route) === null, 'Delayed job available early');
            Carbon::setTestNow(Carbon::now()->addSeconds($delay + 1));
        }
        try {
            $job = $queue->pop($route);
            check($job->getJobId() === $id && $job->payload()['shop'] === $hook['shop'], 'Wrong job or hook');
            $job->fire();
        } finally {
            Carbon::setTestNow();
        }
        check(DispatchProbe::$handled === [$text] && ! $queue->size($route), 'Changed or duplicate delivery');
        $before = unserialize(serialize($events[0]));
        $after = clone $events[1];
        $payload = $after->payload();
        check($before->payload === $after->payload && $after->payload === json_encode($payload, JSON_UNESCAPED_UNICODE)
            && $payload['shop'] === $hook['shop'] && $payload['id'] === $id && $payload['delay'] === $delay
            && ! isset($payload['pushedAt']), 'Laravel payload bytes or fields changed');
        $command = $payload['data']['command'];
        check(($delay === null ? $command : app('encrypter')->decrypt($command)) === serialize(new $class($text)),
            'Listener received a mutated command');
    }

    $hook = [];
    $events = [];
    $action = static function (JobQueueing $event): void {
        $event->job->text = 'listener';
        $event->payload = 'listener';
    };
    $queue->push(new DispatchProbe($text));
    check($events[0]->payload === 'listener' && $events[1]->payload()['data']['command'] === serialize(new DispatchProbe($text)),
        'JobQueueing mutation affected JobQueued');
    $job = $queue->pop();
    check($job->payload()['data']['command'] === serialize(new DispatchProbe($text)), 'Mutation reached Redis');
    $job->delete();

    $events = [];
    $action = static function (): never {
        throw new LogicException('Veto');
    };
    try {
        $queue->push(new DispatchProbe($text));
        throw new RuntimeException('JobQueueing veto ignored');
    } catch (LogicException $error) {
        check($error->getMessage() === 'Veto' && count($events) === 1 && ! $queue->size(), 'Published after veto');
    }
    $action = null;
}

// Fall back before calling a hook's serializer. Never invoke it twice.
$meta = new class implements JsonSerializable
{
    public int $calls = 0;

    public function jsonSerialize(): int
    {
        return ++$this->calls;
    }
};
config(['queue.connections.eager' => ['lazy_dispatch' => false] + $base]);
foreach ([['eager', $text, []], ['horizon-id', 'small', []], ['horizon-id', $text, ['nested' => ['x']]],
    ['horizon-id', $text, ['meta' => $meta]]] as [$name, $value, $hook]) {
    $events = [];
    $connection = app('queue')->connection($name);
    $connection->push(new DispatchProbe($value));
    check(! deferred($events[0]) && ! deferred($events[1]) && $events[0]->payload === $events[1]->payload, 'Expected eager JSON');
    $connection->pop()->delete();
}
check($meta->calls === 1 && $events[0]->payload()['meta'] === 1, 'Hook serialized more than once');

foreach ([[$text."\xff", []], [$text, ['invalid' => "\xff"]]] as [$value, $hook]) {
    $events = [];
    try {
        $queue->push(new DispatchProbe($value));
        throw new RuntimeException('Invalid UTF-8 accepted');
    } catch (InvalidPayloadException $error) {
        check(str_contains($error->getMessage(), 'Error ('.JSON_ERROR_UTF8.')') && ! $events && ! $queue->size(),
            'Invalid payload error lost or delayed');
    }
}
Queue::createPayloadUsing(null);

config(['queue.connections.deferred' => ['after_commit' => true] + $base]);
$db = app('db')->connection('probe');
$queue = app('queue')->connection('deferred');
foreach (['rollback', 'commit'] as $transaction) {
    $events = DispatchProbe::$handled = [];
    $db->beginTransaction();
    $probe = new SecretDispatchProbe($text);
    $queue->push($probe);
    $probe->text = 'changed before commit';
    check(! $events && ! $queue->size(), 'Dispatched before commit');
    if ($transaction === 'rollback') {
        $db->rollBack();
        check(! $events && ! $queue->size(), 'Dispatched after rollback');
    } else {
        $db->commit();
        $job = $queue->pop();
        check(count($events) === 2 && $events[1]->id === $job->getJobId() && $events[0]->payload === $events[1]->payload
            && app('encrypter')->decrypt($events[0]->payload()['data']['command']) === serialize(new SecretDispatchProbe($text)),
            'Commit lost dispatch snapshot');
        $job->fire();
        check(DispatchProbe::$handled === [$text] && ! $queue->size(), 'Commit lost command');
    }
}
echo 'PASS '.getenv('REDIS_CLIENT')." Laravel dispatch event snapshots, eager fallbacks, veto, rollback and commit\n";
