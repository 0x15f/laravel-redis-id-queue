<?php

declare(strict_types=1);

use IdQueue\Codec;
use IdQueue\MigrationWindow;
use Illuminate\Contracts\Encryption\DecryptException;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Encryption\Encrypter;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Events\JobReserved;
use Laravel\Horizon\Events\JobsMigrated;

use function Orchestra\Testbench\container;

function check(bool $ok, string $reason): void
{
    if (! $ok) {
        throw new RuntimeException($reason);
    }
}

// RedisMeter observes all clients on this disposable server.
$client = getenv('REDIS_CLIENT');
check(getenv('REDIS_PORT') === '16382' && in_array($client, ['phpredis', 'predis'], true)
    && isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Use disposable Redis and pass the Horizon fixture');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
require __DIR__.'/../benchmarks/RedisMeter.php';

class WindowProbe
{
    public static array $handled = [];

    public function __construct(public string $text) {}

    public function handle(): void
    {
        self::$handled[] = $this->text;
    }
}

final class SecretWindowProbe extends WindowProbe implements ShouldBeEncrypted {}

$prefix = 'window_'.bin2hex(random_bytes(8));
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
check(config('database.redis.client') === $client && config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:", 'Unexpected Redis config');
$base = [
    'driver' => 'horizon-id', 'queue' => 'orders', 'connection' => 'default', 'migration_batch_size' => 100,
    'codec' => 'zstd', 'compress_encrypted' => true, 'pack_encrypted' => true, 'lazy_events' => true,
];
config([
    'id-queue.dashboard' => true,
    'queue.connections.window' => ['migration_window' => true] + $base,
    'queue.connections.regular' => $base,
]);
$app->register(\IdQueue\ServiceProvider::class);
$queue = app('queue')->connection('window');
$regular = app('queue')->connection('regular');
$redis = $queue->getConnection();
$key = $queue->getQueue(null);
$meter = new RedisMeter('127.0.0.1', 16382);
$migrations = $reservations = $expected = [];
$app['events']->listen(JobsMigrated::class, static function ($event) use (&$migrations) {
    $ids = [];
    foreach ($event->payloads as $payload) {
        $ids[] = $payload->id();
        // A listener's changes must not be carried into a subsequent pop.
        $payload->decoded['data']['command'] = 'listener edit';
        $payload->decoded['attempts'] = 99;
    }
    $migrations[] = $ids;
});
$app['events']->listen(JobReserved::class, static function ($event) use (&$reservations) {
    $reservations[] = [$event->payload->id(), $event->payload->decoded['attempts']];
});
$deliver = static function ($job, string $id, int $attempt = 1) use (&$expected, &$reservations): void {
    check($job && $job->getJobId() === $id && $job->attempts() === $attempt
        && array_shift($reservations) === [$id, $attempt] && ! $reservations, 'Reservation or event mismatch');
    $job->fire();
    check($job->acknowledged && WindowProbe::$handled === [$expected[$id]], 'Unexpected handler result or acknowledgement');
    WindowProbe::$handled = [];
    unset($expected[$id]);
};
$begin = static function ($worker, string $class, int $count = 3) use (
    &$expected, &$migrations, $deliver, $redis, $key
): array {
    check(! $worker->size() && ! $expected, 'Earlier jobs were not drained');
    $migrations = [];
    for ($i = 0; $i < $count; $i++) {
        // Compressible, but still large enough to distinguish a Redis body from the reply metadata.
        $text = str_repeat(base64_encode(random_bytes(16384)), 2);
        $expected[$worker->later(0, new $class($text))] = $text;
    }
    check($redis->zcard("$key:delayed") === $count, 'Expected delayed jobs before polling');
    $job = $worker->pop();
    check(count($migrations) === 1 && count($migrations[0]) === $count
        && count(array_unique($migrations[0])) === $count && ! array_diff($migrations[0], array_keys($expected)),
        'Expected one migration containing every job');
    // Ties are ordered by the internal member, independent of dispatch order.
    $ids = $migrations[0];
    $deliver($job, array_shift($ids));

    return $ids;
};

Carbon::setTestNow($now = Carbon::now()->startOfSecond());
try {
    foreach ([$regular, $queue] as $worker) {
        foreach ([WindowProbe::class, SecretWindowProbe::class] as $class) {
            foreach ($begin($worker, $class) as $id) {
                $body = $redis->hget("$key:bodies", $redis->lindex($key, 0));
                check(strlen($body) > 8192 && Codec::compression($body) === 'zstd', 'Expected a large compressed body');
                $before = $meter->snapshot();
                $job = $worker->pop();
                $bytes = RedisMeter::delta($before, $meter->snapshot())['out_bytes'];
                check($worker === $queue ? $bytes < strlen($body) : $bytes >= strlen($body),
                    "Unexpected reservation transfer of $bytes bytes for $class");
                $deliver($job, $id);
            }
            check(count($migrations) === 1, 'Repeated migration event');
        }
    }

    // Another worker wins the second reservation. The original worker must follow Redis order.
    [$second, $third] = $begin($queue, WindowProbe::class);
    $stolen = $regular->pop();
    $deliver($stolen, $second);
    $deliver($queue->pop(), $third);

    // Polls can migrate the next chunk before reserving the second job
    // from the preceding chunk. None of the four later bodies have to
    // travel again. Check the last reply after all migrations have finished.
    config(['queue.connections.chunks' => [
        'migration_window' => true, 'migration_batch_size' => 2,
    ] + $base]);
    $chunks = app('queue')->connection('chunks');
    $migrations = [];
    for ($i = 0; $i < 5; $i++) {
        $text = str_repeat(base64_encode(random_bytes(8192)), 3);
        $expected[$chunks->later(0, new SecretWindowProbe($text))] = $text;
    }
    for ($i = 0; $i < 5; $i++) {
        $before = $meter->snapshot();
        $job = $chunks->pop();
        $bytes = RedisMeter::delta($before, $meter->snapshot())['out_bytes'];
        check($i < 3 || $bytes < 4096, 'Redownloaded a later chunk');
        $deliver($job, array_merge(...$migrations)[$i]);
    }
    check(array_map('count', $migrations) === [2, 2, 1], 'Unexpected migration batch sizes');

    // The ready member and attempt counter are still authoritative, even on a cache hit.
    [$second, $third] = $begin($queue, WindowProbe::class);
    $redis->hset("$key:attempts", $redis->lindex($key, 0), 4);
    $deliver($queue->pop(), $second, 5);
    $member = $redis->lindex($key, 0);
    $codec = new Codec;
    $changed = $codec->decode($redis->hget("$key:bodies", $member));
    $changed['data']['command'] = serialize(new WindowProbe($expected[$third] = 'replacement'));
    $redis->hset("$key:bodies", $member, $codec->encode($changed));
    $deliver($queue->pop(), $third);

    // A checksum change preserves both member ID and frame length.
    [$second, $third] = $begin($queue, WindowProbe::class);
    $member = $redis->lindex($key, 0);
    $bad = $redis->hget("$key:bodies", $member);
    $bad[8] = $bad[8] ^ "\x01";
    $redis->hset("$key:bodies", $member, $bad);
    try {
        $queue->pop();
        throw new LogicException('Reused a corrupt body');
    } catch (UnexpectedValueException $error) {
        check($redis->hget("$key:quarantine", $member) === $bad && ! $queue->reservedSize() && ! $reservations,
            'Corruption was not quarantined');
        unset($expected[$second]);
    }
    $deliver($queue->pop(), $third);

    // A key rotation between polls must reauthenticate the second command.
    [$second] = $begin($queue, SecretWindowProbe::class, 2);
    $member = $redis->lindex($key, 0);
    $body = $redis->hget("$key:bodies", $member);
    $cipher = app('encrypter');
    try {
        $app->instance('encrypter', new Encrypter(random_bytes(32), 'AES-256-CBC'));
        $queue->pop();
        throw new LogicException('Reused an encrypted command with a missing key');
    } catch (DecryptException) {
        check($queue->delayedSize() === 1 && ! $queue->reservedSize() && ! $reservations
            && $redis->hget("$key:bodies", $member) === $body && (int) $redis->hget("$key:attempts", $member) === 0,
            'Missing key lost a job or consumed an attempt');
    } finally {
        $app->instance('encrypter', $cipher);
    }
    Carbon::setTestNow($now->copy()->addSeconds(61));
    $deliver($queue->pop(), $second);
    check(! $expected && ! $queue->size() && ! $redis->hlen("$key:bodies") && ! $redis->hlen("$key:leases"),
        'Migration left active jobs');
} finally {
    Carbon::setTestNow();
}

// Bound retained bytes, object count and eligibility independently of Carbon.
$codec = new Codec;
$row = [str_repeat('x', 1024), 0];
check(MigrationWindow::capture('q', $redis, [$row, ['tiny', 0], $row]) === null, 'Skipped a gap');
$window = MigrationWindow::capture('q', $redis, [$row, [str_repeat('x', 1048576), 0], $row]);
check(strlen($window->next()) === 1048576, 'Boundary frame rejected');
$window->keep($codec);
check(MigrationWindow::take($codec, 'q', $redis) === null, 'Retained over one MiB');
$window = MigrationWindow::capture('q', $redis, array_fill(0, 110, $row));
for ($i = 0; $i < 100; $i++) {
    check($window->next() === $row[0], 'Lost a predicted frame');
}
$window->keep($codec);
check(MigrationWindow::take($codec, 'q', $redis) === null, 'Retained more than 100 frames');
foreach ([['another', $redis], ['q', new stdClass]] as [$name, $connection]) {
    MigrationWindow::capture('q', $redis, [$row, $row])->keep($codec);
    check(MigrationWindow::take($codec, $name, $connection) === null
        && MigrationWindow::take($codec, 'q', $redis) === null, 'Reused a different queue or connection');
}
MigrationWindow::capture('q', $redis, [$row, $row])->keep($codec);
usleep(2050000);
check(MigrationWindow::take($codec, 'q', $redis) === null, 'Stale prediction survived its deadline');

echo "PASS $client migration window transfers, delivery, contention, corrupt frames and key rotation\n";
