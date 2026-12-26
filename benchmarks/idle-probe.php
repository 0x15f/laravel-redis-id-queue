<?php

declare(strict_types=1);

use IdQueue\DashboardRepository;
use IdQueue\ServiceProvider;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Laravel\Horizon\Contracts\JobRepository;

use function Orchestra\Testbench\container;

require __DIR__.'/RedisMeter.php';
require __DIR__.'/Fixtures.php';

function verify(bool $pass, string $message): void
{
    if (! $pass) {
        throw new RuntimeException($message);
    }
}

class PollJob
{
    public static int $done = 0;
    public static array $hashes = [];

    public function __construct(public int $i, public string $value, public bool $tagged) {}

    public function tags(): array
    {
        return $this->tagged ? ['orders:42'] : [];
    }

    public function handle(): void
    {
        verify($this->i === self::$done && hash('xxh3', $this->value) === self::$hashes[$this->i], 'Incorrect command');
        self::$done++;
    }
}

function cpu(): int
{
    $r = getrusage();

    return ($r['ru_utime.tv_sec'] + $r['ru_stime.tv_sec']) * 1000000 + $r['ru_utime.tv_usec'] + $r['ru_stime.tv_usec'];
}

function calls(Redis $admin): int
{
    $info = $admin->rawCommand('INFO', 'commandstats');
    preg_match_all('/^cmdstat_(evalsha|eval):calls=(\d+),/m', $info, $matches);

    return array_sum($matches[2]);
}

function measure(Closure $operation): array
{
    global $admin, $meter;
    $scripts = calls($admin);
    $before = $meter->snapshot();
    memory_reset_peak_usage();
    $heap = memory_get_usage();
    $cpu = cpu();
    $start = hrtime(true);
    $operation();
    $us = (hrtime(true) - $start) / 1000;
    $cpu = cpu() - $cpu;
    $peak = memory_get_peak_usage() - $heap;
    $redis = RedisMeter::delta($before, $meter->snapshot());
    $scripts = calls($admin) - $scripts;

    return compact('us', 'cpu', 'peak', 'redis', 'scripts');
}

[, $stock, $source, $client, $version, $runId] = $argv;
$src = realpath($source.'/src');
verify($src && chdir($stock) && in_array($client, ['phpredis', 'predis'], true), 'Check source and client');
$admin = new Redis;
$admin->connect('127.0.0.1', 16386, 2);
verify($runId !== '' && $admin->info('server')['run_id'] === $runId, 'Expected dedicated test server');
$meter = new RedisMeter('127.0.0.1', 16386);
$loader = require 'vendor/autoload.php';
final class SecretPollJob extends PollJob implements ShouldBeEncrypted {}

$loader->addPsr4('IdQueue\\', $src.'/');
verify(dirname((new ReflectionClass(ServiceProvider::class))->getFileName()) === $src, 'Unexpected package');
$prefix = bin2hex(random_bytes(8));
foreach ([
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PORT' => '16386', 'REDIS_DB' => '0',
    'REDIS_CLIENT' => $client, 'REDIS_PREFIX' => "$prefix:q:", 'HORIZON_PREFIX' => "$prefix:h:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array',
] as $k => $v) {
    $_ENV[$k] = $_SERVER[$k] = $v;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
verify(config('database.redis.client') === $client && config('database.redis.options.prefix') === "$prefix:q:"
    && config('database.redis.horizon.options.prefix') === "$prefix:h:", 'Unexpected transport');
foreach (['default', 'horizon'] as $name) {
    $target = config("database.redis.$name");
    verify($target['host'] === '127.0.0.1' && (int) $target['port'] === 16386 && empty($target['url'])
        && (int) $target['database'] === 0, 'Unexpected endpoint');
}
config(['id-queue.dashboard' => true, 'id-queue.inline_push' => $version !== 'v0.3.0']);
$app->register(ServiceProvider::class);
$repo = app(JobRepository::class);
verify($repo instanceof DashboardRepository, 'Expected compact history');
$probe = $version === 'probe';
$base = ['driver' => 'horizon-id', 'connection' => 'default', 'retry_after' => 900,
    'queue' => 'orders', 'codec' => 'zstd', 'threshold' => 1024, 'compress_encrypted' => true];
config(['queue.connections.reader' => ['idle_probe' => $probe] + $base, 'queue.connections.writer' => $base]);
$reader = app('queue')->connection('reader');
$writer = app('queue')->connection('writer');
$emit = static function (string $case, int $n, array $metrics, array $details = []) use ($version, $client, $probe): void {
    echo json_encode(compact('version', 'client', 'probe', 'case', 'n', 'metrics') + $details, JSON_THROW_ON_ERROR).PHP_EOL;
};

foreach (['empty', 'multi', 'future', 'held'] as $case) {
    $names = $case === 'multi' ? ['orders', 'mailers', 'billing', 'imports'] : ['orders'];
    if ($case === 'future') {
        $writer->later(3600, new PollJob(0, 'future', false));
    } elseif ($case === 'held') {
        $writer->push(new PollJob(0, 'held', false));
        $held = $writer->pop();
        verify($held && $held->attempts() === 1, 'Expected a live lease');
    }
    $poll = static function (int $n) use ($names, $reader) {
        $len = count($names);
        for ($i = 0; $i < $n; $i++) {
            $index = $i % $len;
            verify($reader->pop($names[$index], $index) === null, 'Reserved unexpected job');
        }
    };
    $poll(32);
    $n = 620;
    $emit($case, $n, measure(fn () => $poll($n)));
    if ($case === 'future') {
        verify($reader->delayedSize() === 1 && $reader->clear() === 1, 'Expected one future job');
    } elseif ($case === 'held') {
        $held->delete();
        verify($held->acknowledged, 'Lost live reservation');
    }
}

foreach ([[256, false, false], [4096, true, true], [65536, false, true]] as [$size, $tagged, $encrypted]) {
    $n = 40;
    $jobs = [];
    $class = $encrypted ? SecretPollJob::class : PollJob::class;
    for ($i = 0; $i < $n; $i++) {
        $text = Fixtures::make('catalog', $size, $i);
        $jobs[] = new $class($i, $text, $tagged);
        PollJob::$hashes[$i] = hash('xxh3', $text);
    }
    foreach ([0, 2, 12] as $gap) {
        // Exhaust any earlier cooldown before the warmup job resets the streak.
        $poll(40);
        $writer->push($jobs[0]);
        $reader->pop()->fire();
        PollJob::$done = 0;
        $ids = $latencies = [];
        $metrics = measure(static function () use ($writer, $reader, $jobs, &$ids, &$latencies, $gap) {
            foreach ($jobs as $job) {
                for ($i = 0; $i < $gap; $i++) {
                    verify($reader->pop() === null, 'Unexpected backlog');
                }
                $ids[] = $id = $writer->push($job);
                $start = hrtime(true);
                $next = $reader->pop();
                $latencies[] = (hrtime(true) - $start) / 1000;
                verify($next && $next->getJobId() === $id && $next->attempts() === 1, 'Late or incorrect delivery');
                $next->fire();
                verify($next->acknowledged, 'Expected acknowledgement');
            }
        });
        verify(PollJob::$done === $n && $reader->size() === 0 && count(array_unique($ids)) === $n, 'Incomplete batch');
        $history = $repo->getJobs($ids);
        verify($history->pluck('id')->all() === $ids, 'Incorrect dashboard order');
        foreach ($history as $i => $record) {
            $payload = json_decode($record->payload, true, flags: JSON_THROW_ON_ERROR);
            $command = $payload['data']['command'];
            verify($record->status === 'completed' && $payload['tags'] === $jobs[$i]->tags()
                && ($encrypted ? app('encrypter')->decrypt($command) : $command) === serialize($jobs[$i]), 'History mismatch');
        }
        unset($history, $payload, $command);
        $emit('jobs', $n, $metrics, compact('gap', 'size', 'encrypted', 'tagged', 'latencies'));
        PollJob::$done = 0;
    }
}
