<?php

// REDIS_PORT=16382 REDIS_CLIENT=phpredis php tests/recovery.php /path/to/horizon

declare(strict_types=1);

use IdQueue\Codec;
use IdQueue\ServiceProvider;
use IdQueue\Store;
use Illuminate\Contracts\Queue\ShouldQueue;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

verify(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass a Horizon checkout with Testbench');
verify(getenv('REDIS_PORT') === '16382', 'Use disposable Redis on loopback port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class MirroredProbe implements ShouldQueue
{
    public static int $runs = 0;

    public function __construct(public string $data) {}

    public function handle(): void
    {
        self::$runs++;
    }
}

$prefix = 'repair_'.bin2hex(random_bytes(12)).':';
foreach (['REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => $prefix, 'CACHE_STORE' => 'array'] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
$config = config('database.redis.default');
verify($config['host'] === '127.0.0.1' && (int) $config['port'] === 16382 && empty($config['url'])
    && config('database.redis.options.prefix') === $prefix, 'Unsafe Redis configuration');

$redis = app('redis')->connection('default');
$key = 'idq:{recovery}';
$protected = new Store($redis, $key, true);
$plain = new Store($redis, $key);
$codec = new Codec('zstd');
$payload = ['command' => str_repeat("test\0\xff", 1024)];
$body = $codec->encode($payload);
$bad = substr($body, 0, -1);
$receipt = "{\"event\":\"completed\"}\n";

try {
    $app->register(ServiceProvider::class);
    config(['queue.connections.protected' => [
        'driver' => 'redis-id', 'connection' => 'default', 'queue' => 'recovery', 'mirror_bodies' => true,
    ]]);
    $queue = app('queue')->connection('protected');
    $queue->push(new MirroredProbe(str_repeat('catalog item', 512)));
    $id = $redis->lindex($key, 0);
    $copy = $redis->hget("$key:mirror", $id);
    verify(is_string($copy) && Codec::compression($copy) === 'zstd', 'Queue did not mirror compressed body');
    $redis->hset("$key:bodies", $id, 'corrupt');
    $job = $queue->pop();
    verify($job->attempts() === 1 && $redis->hget("$key:bodies", $id) === $copy, 'Queue did not repair before execution');
    $job->fire();
    verify(MirroredProbe::$runs === 1 && $queue->size() === 0 && ! $redis->exists("$key:mirror"), 'Queue cleanup failed');

    $plain->push('legacy', $body, 0, null);
    verify(! $redis->exists("$key:mirror"), 'Opt-out created mirror');
    verify($protected->reserve('old', 10) === ['legacy', $body, 0], 'Existing job unreadable');
    verify($redis->hget("$key:mirror", 'legacy') === $body, 'No mirror added on reservation');
    verify($plain->ack('legacy', 'old') && ! $redis->exists("$key:mirror"), 'Default ack leaked a mirror');
    verify(! $redis->exists("$key:receipts") && ! $redis->exists("$key:receipt-due"), 'Default ack saved receipts');

    $protected->push('first', $body, 0, null);
    $protected->push('second', $body, 1, 5);
    $redis->del("$key:bodies");
    verify($plain->oldest() === $body, 'Oldest fallback failed');
    verify($plain->inspect('pending') === [[$body, 0]], 'Pending fallback failed');
    verify($plain->inspect('delayed') === [[$body, 1]], 'Delayed fallback failed');
    verify($plain->migrate(5, 20) === [[$body, 1]], 'Migration fallback failed');
    verify($plain->reserve('one', 10) === ['first', $body, 0], 'First job lost');
    verify($redis->hget("$key:bodies", 'first') === $body, 'Failed to restore primary');
    verify($plain->ack('first', 'one'), 'Ack failed after repair');
    verify($plain->reserve('two', 10) === ['second', $body, 1], 'Second job lost');
    $redis->del("$key:mirror");
    verify($plain->release('second', 'two', 7), 'Unable to release');
    $protected->migrate(7, 20);
    verify($protected->reserve('three', 10) === ['second', $body, 2], 'Retry lost attempts');
    verify($redis->hget("$key:mirror", 'second') === $body, 'Mirror not restored');
    verify($plain->ack('second', 'three'), 'Retry ack failed');

    $protected->push('torn', $body, 0, null);
    $redis->hset("$key:bodies", 'torn', $bad);
    verify($protected->reserve('expired', 10) === ['torn', $bad, 0], 'Expected damaged primary');
    $protected->migrate(11, 20);
    $protected->reserve('live', 20);
    try {
        $protected->decode($codec, 'torn', 'expired', $bad);
        throw new LogicException('Expired lease allowed repair');
    } catch (RuntimeException $e) {
        verify(str_contains($e->getMessage(), 'Reservation changed'), 'Unexpected repair exception');
    }
    verify($redis->hget("$key:bodies", 'torn') === $bad, 'Stale lease wrote a body');
    verify($plain->decode($codec, 'torn', 'live', $bad) === $payload, 'Corrupt primary fallback failed');
    verify($redis->hget("$key:bodies", 'torn') === $body, 'Corrupt primary stayed corrupt');
    verify(! $plain->ack('torn', 'expired', $receipt, 20) && ! $redis->exists("$key:receipts"), 'Stale receipt saved');
    $redis->del("$key:bodies");
    verify($plain->ack('torn', 'live', $receipt, 25), 'Receipt ack failed');
    verify($redis->hget("$key:receipts", 'torn') === $receipt.$body
        && (int) $redis->zscore("$key:receipt-due", 'torn') === 25, 'Incomplete receipt');
    verify(! $redis->exists("$key:mirror"), 'Mirror survived receipt ack');

    $protected->push('corrupt', $body, 0, null);
    $redis->hset("$key:bodies", 'corrupt', $bad);
    $redis->hset("$key:mirror", 'corrupt', 'also damaged');
    $protected->reserve('four', 25);
    try {
        $protected->decode($codec, 'corrupt', 'four', $bad);
        throw new LogicException('Accepted corrupt mirror');
    } catch (UnexpectedValueException|LengthException) {
        verify($plain->quarantine('corrupt', 'four'), 'Quarantine failed');
    }
    verify($redis->hget("$key:quarantine", 'corrupt') === $bad && ! $redis->exists("$key:mirror"), 'Quarantine cleanup failed');

    $plain->push('lost', $body, 0, null);
    $redis->del("$key:bodies");
    $protected->push('next', $body, 0, null);
    try {
        $protected->reserve('five', 30);
        throw new LogicException('Accepted missing body');
    } catch (UnexpectedValueException $e) {
        verify(str_contains($e->getMessage(), 'lost') && $redis->hget("$key:quarantine", 'lost') === '', 'Lost ID missing');
    }
    verify($protected->reserve('six', 30) === ['next', $body, 0], 'Missing body blocked subsequent jobs');
    $redis->del("$key:bodies");
    verify($plain->clear() === 1 && ! $redis->exists("$key:mirror"), 'Clear failed after primary loss');
    verify((int) $redis->hlen("$key:quarantine") === 2 && (int) $redis->hlen("$key:receipts") === 1
        && (int) $redis->zcard("$key:receipt-due") === 1, 'Clear removed recovery data');

    $protected->push('vanished', $body, 0, null);
    $protected->reserve('seven', 35);
    $redis->del("$key:bodies");
    $redis->del("$key:mirror");
    try {
        $protected->ack('vanished', 'seven', $receipt, 30);
        throw new LogicException('Receipt written without a body');
    } catch (RuntimeException $e) {
        verify(str_contains($e->getMessage(), 'Cannot save a completion receipt.'), 'Unexpected ack error');
    }
    verify($protected->counts() === [0, 0, 1] && ! $redis->hexists("$key:receipts", 'vanished'),
        'Partial acknowledgement after missing body');

    echo 'PASS '.config('database.redis.client')." mirror recovery, quarantine, stale leases, ack receipts and cleanup\n";
} finally {
    $plain->clear();
    foreach ([':quarantine', ':receipts', ':receipt-due'] as $suffix) {
        $redis->del($key.$suffix);
    }
}
