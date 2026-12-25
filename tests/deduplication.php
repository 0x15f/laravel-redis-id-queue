<?php

declare(strict_types=1);

use IdQueue\Middleware\OncePerOperation;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Support\Carbon;

use function Orchestra\Testbench\container;

if (! isset($argv[1]) || ! is_file($argv[1].'/vendor/autoload.php')) {
    throw new RuntimeException('Pass the Horizon checkout path.');
}

chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

function verify(bool $condition, string $message): void
{
    if (! $condition) {
        throw new RuntimeException($message);
    }
}

final class OperationProbe
{
    use InteractsWithQueue;

    public static int $runs = 0;

    public function __construct(public string $key)
    {
    }

    public function middleware(): array
    {
        return [new OncePerOperation($this->key, lockSeconds: 30, releaseAfter: 7, store: 'guard')];
    }

    public function handle(): void
    {
        self::$runs++;
    }
}

$prefix = 'guard_'.bin2hex(random_bytes(8)).':';
foreach ([
    'QUEUE_CONNECTION' => 'redis',
    'CACHE_STORE' => 'array',
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PORT' => '16382',
    'REDIS_PREFIX' => $prefix,
    'HORIZON_PREFIX' => $prefix.'horizon:',
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});

$connection = config('database.redis.default');
verify($connection['host'] === '127.0.0.1' && (int) $connection['port'] === 16382
    && empty($connection['url']) && config('database.redis.options.prefix') === $prefix, 'Unsafe Redis target');

config([
    'cache.stores.guard' => ['driver' => 'redis', 'connection' => 'default', 'prefix' => $prefix],
    'queue.connections.probe' => ['driver' => 'redis-id', 'queue' => $prefix, 'codec' => 'none'],
]);
$app->register(IdQueue\ServiceProvider::class);
$queue = app('queue')->connection('probe');
foreach (['invoice:1', 'invoice:1', 'invoice:2'] as $key) {
    $queue->push(new OperationProbe($key));
}
for ($i = 0; $i < 3; $i++) {
    $queue->pop()->fire();
}
verify(OperationProbe::$runs === 2 && $queue->size() === 0, 'Duplicates must be acknowledged without running twice');

// Simulate death after the middleware returns but before Laravel acknowledges the job.
$command = new OperationProbe('invoice:3');
$queue->push($command);
$command->setJob($queue->pop());
$command->middleware()[0]->handle($command, static fn ($job) => $job->handle());
verify($queue->reservedSize() === 1 && OperationProbe::$runs === 3, 'Missing unacknowledged operation');
Carbon::setTestNow(now()->addMinutes(5));
try {
    $queue->pop()->fire();
    verify(OperationProbe::$runs === 3 && $queue->size() === 0, 'Redelivery repeated a completed operation');
} finally {
    Carbon::setTestNow();
}

$mustSkip = static fn () => throw new RuntimeException('Unexpected duplicate execution');
$run = static fn () => 42;
$probe = static fn () => (new OperationProbe('test'))->withFakeQueueInteractions();
$guard = new OncePerOperation('overlap', releaseAfter: 7, store: 'guard');
$guard->handle($probe(), static function () use ($probe, $mustSkip) {
    $other = $probe();
    (new OncePerOperation('overlap', releaseAfter: 7, store: 'guard'))->handle($other, $mustSkip);
    verify($other->job->isReleased() && $other->job->releaseDelay === 7, 'Contending job must be released');
});
$guard->handle($probe(), $mustSkip);

foreach (['release', 'fail', 'delete', 'exception'] as $action) {
    $guard = new OncePerOperation($action, store: 'guard');
    try {
        $guard->handle($probe(), static function ($job) use ($action) {
            if ($action === 'exception') {
                throw new DomainException('Retry this job.');
            }
            $job->{$action}();
        });
        verify($action !== 'exception', 'Handler exception was swallowed');
    } catch (DomainException $e) {
        verify($action === 'exception', 'Unexpected exception');
    }
    verify($guard->handle($probe(), $run) === 42, "Retry blocked after $action");
    $guard->handle($probe(), $mustSkip);
}

config([
    'database.connections.guard' => ['driver' => 'sqlite', 'database' => ':memory:'],
    'cache.stores.sql_guard' => ['driver' => 'database', 'connection' => 'guard', 'table' => 'cache'],
]);
$db = app('db')->connection('guard');
$db->statement('CREATE TABLE cache (key TEXT PRIMARY KEY, value TEXT, expiration INTEGER)');
$db->statement('CREATE TABLE cache_locks (key TEXT PRIMARY KEY, owner TEXT, expiration INTEGER)');
$sql = new OncePerOperation('sql', store: 'sql_guard');
verify($sql->handle($probe(), $run) === 42, 'Database operation did not run');
$sql->handle($probe(), $mustSkip);

$expires = new OncePerOperation('expires', rememberSeconds: 1, store: 'guard');
$expires->handle($probe(), $run);
$expires->handle($probe(), $mustSkip);
usleep(1100000);
verify($expires->handle($probe(), $run) === 42, 'Marker should expire');

try {
    (new OncePerOperation('invalid', store: 'array'))->handle($probe(), $mustSkip);
    throw new RuntimeException('Local cache accepted');
} catch (LogicException $e) {
    verify(str_contains($e->getMessage(), 'shared Redis'), 'Unexpected cache error');
}

echo "OncePerOperation passed dispatch, duplicate acknowledgement, contention, retries and expiry.\n";
