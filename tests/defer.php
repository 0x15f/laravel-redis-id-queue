<?php

// REDIS_PORT=16382 php -d disable_functions=lz4_uncompress_raw tests/defer.php /path/to/horizon
use IdQueue\Codec;
use IdQueue\ServiceProvider;
use IdQueue\Store;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Support\Carbon;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $reason): void
{
    if (! $ok) {
        throw new RuntimeException($reason);
    }
}

verify(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass a Horizon checkout with Testbench');
verify(getenv('REDIS_PORT') === '16382', 'Use disposable Redis on loopback port 16382');
verify(function_exists('lz4_compress_raw') && ! function_exists('lz4_uncompress_raw'), 'Disable only lz4_uncompress_raw');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class DeferProbe implements ShouldQueue
{
    public function __construct(public string $body) {}
}

final class PackedDeferProbe extends DeferProbe implements \Illuminate\Contracts\Queue\ShouldBeEncrypted {}

$packed = in_array('--packed', $argv, true);
$metadata = in_array('--metadata', $argv, true);
$defaults = in_array('--defaults', $argv, true);
$prefix = 'defer_'.bin2hex(random_bytes(8));
foreach (['APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'REDIS_HOST' => '127.0.0.1', 'REDIS_CLIENT' => 'phpredis', 'REDIS_PREFIX' => "$prefix:q:",
    'HORIZON_PREFIX' => "$prefix:h:", 'CACHE_STORE' => 'array'] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
$app->register(ServiceProvider::class);
foreach (['default', 'horizon'] as $name) {
    $target = config("database.redis.$name");
    verify($target['host'] === '127.0.0.1' && (int) $target['port'] === 16382 && empty($target['url']), 'Unsafe Redis target');
}
verify(config('database.redis.client') === 'phpredis' && config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:", 'Expected isolated PhpRedis connections');

foreach (['redis-id', 'horizon-id'] as $driver) {
    config(["queue.connections.$driver" => [
        'compress_encrypted' => $packed, 'pack_encrypted' => $packed,
        'compact_metadata' => $metadata,
        'compact_defaults' => $defaults,
        'driver' => $driver, 'connection' => 'default', 'queue' => $driver, 'codec' => 'lz4',
    ]]);
    $queue = app('queue')->connection($driver);
    $redis = $queue->getConnection();
    $key = $queue->getQueue($driver);
    $store = new Store($redis, $key);
    $now = Carbon::now()->startOfSecond();
    Carbon::setTestNow($now);

    try {
        $class = $packed ? PackedDeferProbe::class : DeferProbe::class;
        $queue->push(new $class(str_repeat('queue-data', 2048)));
        $id = $redis->lindex($key, 0);
        $bytes = $redis->hget("$key:bodies", $id);
        $version = $defaults ? 5 : ($metadata ? 4 : ($packed ? 3 : 1));
        verify(ord($bytes[2]) === $version, 'Unexpected queue frame');
        verify(Codec::compression($bytes) === 'lz4', 'Job must require LZ4');
        verify($redis->hget("$key:attempts", $id) === '0', 'Invalid starting attempt count');

        try {
            $queue->pop();
            throw new LogicException('Expected decoder failure');
        } catch (RuntimeException $error) {
            verify($error::class === RuntimeException::class && str_contains($error->getMessage(), 'LZ4 requires'),
                'Expected a missing codec error');
        }

        verify($store->counts() === [0, 1, 0], 'Expected only one delayed job');
        verify($redis->zscore("$key:delayed", $id) === (float) ($now->timestamp + 60), 'Wrong deferral deadline');
        verify(! $redis->hexists("$key:leases", $id), 'Stale lease');
        verify(! $redis->hlen("$key:quarantine"), 'Unexpected quarantine');
        verify($redis->hget("$key:bodies", $id) === $bytes, 'Deferred job bytes changed');
        verify($redis->hget("$key:attempts", $id) === '0', 'Missing decoder consumed an attempt');

        // Advance the migration clock to verify the exact retry boundary without sleeping.
        $store->migrate($now->timestamp + 59, 1, false);
        verify($store->counts() === [0, 1, 0], 'Retry released early');
        $store->migrate($now->timestamp + 60, 1, false);
        $token = bin2hex(random_bytes(16));
        verify($store->reserve($token, $now->timestamp + 150) === [$id, $bytes, 0], 'Retry changed ID, bytes or attempts');
        verify($store->ack($id, $token) && $queue->size() === 0, 'Could not acknowledge retry');
        echo "PASS $driver missing LZ4 decoder deferred 60s, identical ID and bytes, no quarantine or attempt consumed\n";
    } finally {
        Carbon::setTestNow();
        $store->clear();
    }
}
