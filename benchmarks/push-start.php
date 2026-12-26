<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Laravel\Horizon\Contracts\MetricsRepository;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function cpu(): int
{
    $usage = getrusage();

    return 1000000 * ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec'])
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

function counters(Redis $client): array
{
    $info = $client->rawCommand('INFO', 'commandstats');
    preg_match_all('/^cmdstat_(evalsha|eval|set|smembers|scard):calls=(\d+),/m', $info, $matches);

    return array_combine($matches[1], array_map('intval', $matches[2]))
        + ['set' => 0, 'evalsha' => 0, 'eval' => 0, 'smembers' => 0, 'scard' => 0];
}

$client = getenv('REDIS_CLIENT');
verify(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php')
    && getenv('REDIS_PORT') === '16382' && in_array($client, ['phpredis', 'predis'], true),
    'Pass the Horizon fixture and use an isolated Redis on port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
require __DIR__.'/RedisMeter.php';

class ProducerProbe implements ShouldBeEncrypted
{
    public static int $runs = 0;

    public function __construct(public string $value) {}

    public function handle(): void
    {
        verify($this->value === str_repeat('catalog:', 512), 'Wrong job');
        self::$runs++;
    }
}

final class TaggedProducerProbe extends ProducerProbe
{
    public function tags(): array
    {
        return ['inventory:42'];
    }
}

$tagged = in_array('--tagged', $argv, true);
$previous = in_array('--previous', $argv, true);
$prefix = 'start_'.bin2hex(random_bytes(8));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_DB' => '0', 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $name => $value) {
    $_ENV[$name] = $_SERVER[$name] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $redis = config("database.redis.$name");
    verify($redis['host'] === '127.0.0.1' && (int) $redis['port'] === 16382 && empty($redis['url'])
        && (int) $redis['database'] === 0, 'Unsafe Redis target');
}
verify(config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:"
    && config('database.redis.client') === $client, 'Unexpected Redis settings');
config(['id-queue.dashboard' => true, 'id-queue.inline_metrics' => true, 'id-queue.inline_push' => $tagged]);
$app->register(\IdQueue\ServiceProvider::class);
$manager = app('redis');
$admin = new Redis;
$admin->connect('127.0.0.1', 16382);
$meter = new RedisMeter('127.0.0.1', 16382);
$type = $tagged ? TaggedProducerProbe::class : ProducerProbe::class;
$probe = new $type(str_repeat('catalog:', 512));
$queues = [];
foreach (['off' => 'old', 'on' => 'new'] as $mode => $name) {
    config(['id-queue.inline_push' => $mode === 'on', "queue.connections.$name" => [
        'driver' => 'horizon-id', 'queue' => $name, 'connection' => 'default', 'codec' => 'zstd',
        'compress_encrypted' => true, 'pack_encrypted' => true, 'compact_metadata' => true,
    ]]);
    $queue = $queues[$mode] = app('queue')->connection($name);
    // Warm scripts and the Laravel worker. The first timed push still
    // requires a fresh marker on every new Horizon connection.
    $queue->push($probe);
    $queue->pop()->fire();
}

$total = 2;
foreach ([1, 8, 64] as $n) {
    for ($trial = 1; $trial <= 12; $trial++) {
        foreach ($trial % 2 ? $queues : array_reverse($queues) as $mode => $queue) {
            $manager->purge('horizon');
            $manager->connection('horizon')->ping();
            $before = counters($admin);
            $start = $meter->snapshot();
            $base = memory_get_usage();
            memory_reset_peak_usage();
            $cpu = cpu();
            $elapsed = hrtime(true);
            for ($i = 0; $i < $n; $i++) {
                $queue->push($probe);
            }
            $elapsed = (hrtime(true) - $elapsed) / 1000;
            $cpu = cpu() - $cpu;
            $peak = memory_get_peak_usage() - $base;
            $stats = RedisMeter::delta($start, $meter->snapshot());
            $after = counters($admin);
            $markers = $after['set'] - $before['set'];
            $scripts = $after['evalsha'] - $before['evalsha'];
            $cards = $after['scard'] - $before['scard'];
            $members = $after['smembers'] - $before['smembers'];
            $check = $tagged && $mode === 'on' && ! $previous;
            verify($cards === ($check ? $n : 0) && $members === ($tagged && ! $check ? $n : 0), 'Wrong monitoring calls');
            verify($after['eval'] === $before['eval'] && $markers === (int) ($mode === 'on')
                && $scripts === ($mode === 'on' ? $n : 2 * $n), 'Unexpected Redis write counts');
            for ($i = 0; $i < $n; $i++) {
                $queue->pop()->fire();
            }
            $total += $n;
            verify($queue->size() === 0 && ProducerProbe::$runs === $total
                && app(MetricsRepository::class)->throughputForJob($type) === $total,
                'Wrong completion count');
            $traffic = $stats['total_bytes'];
            $redisCpu = $stats['cpu_us'];
            echo json_encode(compact('client', 'mode', 'n', 'trial', 'elapsed', 'cpu', 'peak', 'traffic',
                'redisCpu', 'markers', 'scripts', 'tagged', 'previous', 'members', 'cards'), JSON_THROW_ON_ERROR).PHP_EOL;
        }
    }
}
