<?php

declare(strict_types=1);

use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Queue\WorkerOptions;
use Laravel\Horizon\Contracts\JobRepository;

use function Orchestra\Testbench\container;

const PRODUCERS = 2;
const CONSUMERS = 4;
const CHANNEL = 'soak';
const MARKER = 'synthetic-catalog-row-';

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function productData(int $n): string
{
    $row = json_encode(['sku' => MARKER.$n, 'group' => $n % 31, 'price' => $n % 997,
        'size' => ['small', 'medium', 'large'][$n % 3]], JSON_THROW_ON_ERROR);

    // Keep both plain and encrypted commands above the lazy event threshold.
    $minimum = getenv('SOAK_LAZY_EVENTS') === '1' ? 320 : 70;

    return str_repeat($row."\n", $minimum + $n % 110);
}

function releases(int $n): bool
{
    return $n % 10 === 3 || $n % 10 === 8;
}

check(getenv('SOAK_REDIS_PORT') === '16381' && ! getenv('REDIS_URL'), 'Use isolated loopback Redis port 16381');
check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php') && chdir($argv[1]), 'Pass the Horizon test checkout');
$jobs = (int) ($argv[2] ?? 20000);
check($jobs >= 100 && $jobs <= 100000 && $jobs % 10 === 0, 'Use a multiple of 10 between 100 and 100000');
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class CatalogJob implements ShouldQueue
{
    use Queueable;

    public function __construct(public int $n, public string $rows) {}

    public function handle(): void
    {
        check($this->rows === productData($this->n), "Changed body {$this->n}");
        $audit = app('redis')->connection();
        if (releases($this->n) && $this->attempts() === 1) {
            $audit->incr('releases');
            $this->release(0);

            return;
        }

        $expected = $this->n === 0 || releases($this->n) ? 2 : 1;
        check($expected === $this->attempts(), "Unexpected attempt for {$this->n}");
        check((bool) $audit->hsetnx('handled', (string) $this->n, $this->job->getJobId()),
            "Duplicate business effect for {$this->n}");
    }
}

final class EncryptedCatalogJob extends CatalogJob implements ShouldBeEncrypted {}

function connectApp(string $prefix): array
{
    $app = container()->createApplication();
    set_exception_handler(static function (Throwable $e): never {
        fwrite(STDERR, $e.PHP_EOL);
        exit(1);
    });
    foreach (['default', 'horizon'] as $name) {
        $db = config("database.redis.$name");
        check($db['host'] === '127.0.0.1' && (int) $db['port'] === 16381
            && (int) $db['database'] === 0 && empty($db['url']), 'Unexpected Redis target');
    }
    check(config('database.redis.options.prefix') === "$prefix:app:" &&
        config('database.redis.horizon.options.prefix') === "$prefix:dashboard:", 'Invalid prefix');
    config([
        'id-queue.dashboard' => true,
        'id-queue.reuse_pending' => getenv('SOAK_REUSE_PENDING') === '1',
        'queue.connections.soak' => [
            'driver' => 'horizon-id', 'connection' => 'default', 'queue' => CHANNEL,
            'retry_after' => 4, 'codec' => 'zstd', 'required_codecs' => ['zstd'],
            'compress_encrypted' => true, 'mirror_bodies' => true,
            'lazy_events' => getenv('SOAK_LAZY_EVENTS') === '1',
            'pack_encrypted' => getenv('SOAK_PACK_ENCRYPTED') === '1',
            'dashboard_receipts' => getenv('SOAK_REUSE_PENDING') !== '1',
        ],
    ]);
    $app->register(\IdQueue\ServiceProvider::class);

    if (config('id-queue.reuse_pending')) {
        $app['events']->listen(\Laravel\Horizon\Events\JobPending::class, static function ($event) {
            $frame = $event->payload->frame();
            if (strlen($frame) >= 512) {
                check($event->payload->pendingKey() !== null, 'Expected a reusable Horizon frame');
            }
        });
    }

    return [app('redis')->connection(), app('queue')->connection(CHANNEL)];
}

function awaitSignal(Closure $ready, int $seconds): void
{
    $deadline = time() + $seconds;
    while (! $ready()) {
        check(time() < $deadline, 'Barrier timed out');
        usleep(5000);
    }
}

function dispatchJob($queue, $audit, int $n): void
{
    $class = $n % 2 ? CatalogJob::class : EncryptedCatalogJob::class;
    $job = new $class($n, productData($n));
    $id = $n > 0 && $n % 17 === 0 ? $queue->later(1, $job) : $queue->push($job);
    check((bool) $audit->hsetnx('sent', (string) $n, $id), "Duplicate producer ID $n");
}

function memorySample(): array
{
    $status = file_get_contents('/proc/self/status');
    check(preg_match('/^VmRSS:\s+(\d+)/m', $status, $rss) && preg_match('/^VmHWM:\s+(\d+)/m', $status, $peak),
        'Expected Linux process memory statistics');

    return ['rss_kib' => (int) $rss[1], 'rss_peak_kib' => (int) $peak[1],
        'heap_kib' => round(memory_get_usage() / 1024), 'heap_peak_kib' => round(memory_get_peak_usage() / 1024),
        'timers' => count(app(\Laravel\Horizon\Stopwatch::class)->timers)];
}

function cpu(): float
{
    $r = getrusage();

    return $r['ru_utime.tv_sec'] + $r['ru_stime.tv_sec']
        + ($r['ru_utime.tv_usec'] + $r['ru_stime.tv_usec']) / 1e6;
}

function runProcess(string $role, int $number, string $prefix, int $jobs): void
{
    pcntl_alarm(480);
    [$audit, $queue] = connectApp($prefix);
    $audit->incr('ready');
    if ($role === 'crash') {
        awaitSignal(fn () => $audit->exists('reserved-probe'), 60);
        $probe = $queue->pop();
        check($probe && $probe->getJobId() === $audit->hget('sent', '0'), 'Expected crash probe');
        $audit->set('probe-reserved', '1');
        posix_kill(getmypid(), SIGKILL);
        throw new RuntimeException('Crash injection failed');
    }

    $worker = app('queue.worker');
    $options = new WorkerOptions(maxTries: 3);
    awaitSignal(fn () => $audit->exists('go'), 60);
    $startCpu = cpu();
    $count = 0;
    $samples = [];
    if ($role === 'producer') {
        for ($n = $number + 1; $n < $jobs; $n += PRODUCERS) {
            dispatchJob($queue, $audit, $n);
            $count++;
        }
        $audit->incr('producers-done');
    } else {
        $lastProgress = time();
        while (true) {
            $job = $queue->pop();
            if (! $job) {
                if ((int) $audit->get('producers-done') === PRODUCERS && $queue->size() === 0) {
                    break;
                }
                check(time() - $lastProgress < 30, 'Missing jobs or stalled producer');
                usleep(2000);
                continue;
            }
            $worker->process(CHANNEL, $job, $options);
            $lastProgress = time();
            unset($job);
            if (++$count === 200 || $count % 5000 === 0) {
                $samples[$count] = memorySample();
            }
        }
    }
    $audit->hset('processes', "$role-$number", json_encode([
        'count' => $count, 'cpu_seconds' => round(cpu() - $startCpu, 4),
        'samples' => $samples, 'final' => memorySample(),
    ], JSON_THROW_ON_ERROR));
}

function auditHistory($audit, $queue, int $jobs): array
{
    $dash = app('redis')->connection('horizon');
    $repo = app(JobRepository::class);
    $sent = $audit->hgetall('sent');
    $done = $audit->hgetall('handled');
    ksort($sent);
    ksort($done);
    check(array_keys($sent) === range(0, $jobs - 1) && count(array_unique($sent)) === $jobs, 'Missing dispatch or duplicate UUID');
    check($sent === $done, 'Delivery ledger differs from producer ledger');
    check($queue->size() === 0, 'Live queue entries after drain');
    foreach (['', ':attempts', ':leases', ':bodies', ':mirror', ':reserved', ':delayed', ':notify',
        ':receipts', ':receipt-due', ':quarantine'] as $suffix) {
        check(! $audit->exists($queue->getQueue(null).$suffix), "Orphan queue state $suffix");
    }
    check((int) $dash->zcard('completed_jobs') === $jobs && ! $dash->zcard('pending_jobs')
        && ! $dash->zcard('failed_jobs'), 'Unexpected Horizon indexes');

    $bytes = [0, 0];
    foreach (array_chunk($sent, 50, true) as $batch) {
        $records = $repo->getJobs(array_values($batch))->keyBy('id');
        $frames = $dash->pipeline(function ($pipe) use ($batch) {
            foreach ($batch as $id) {
                $pipe->hget($id, 'payload');
            }
        });
        foreach ($batch as $n => $uuid) {
            $record = $records->get($uuid);
            check($record && $record->status === 'completed', "Horizon completion missing for $n");
            $body = json_decode($record->payload, true, flags: JSON_THROW_ON_ERROR);
            $attempts = $n === 0 || releases($n) ? 2 : 1;
            check($body['attempts'] === $attempts && $body['uuid'] === $uuid, "Stale attempt for $n");
            $frame = array_shift($frames);
            $size = strlen($frame);
            $version = $n % 2 ? 1 : (config('queue.connections.soak.pack_encrypted') ? 3 : 2);
            check(str_starts_with($frame, 'IQ'.chr($version))
                && \IdQueue\Codec::compression($frame) === 'zstd', "Wrong stored format for $n");
            check($size > 0 && $size < strlen(productData($n)), "Compression missing for $n ($size bytes)");
            if ($n % 2 === 0) {
                check(! str_contains($frame, MARKER) && ! str_contains($record->payload, MARKER) &&
                    ! str_starts_with($body['data']['command'], 'O:'), "Encrypted command exposed for $n");
            }
            $bytes[$n % 2] += $size;
        }
    }
    check((int) $audit->get('releases') === intdiv($jobs, 5), 'Unexpected release count');

    return ['encrypted' => round($bytes[0] * 2 / $jobs), 'plain' => round($bytes[1] * 2 / $jobs)];
}

function cleanup(Redis $redis, string $prefix): void
{
    $cursor = null;
    do {
        $keys = $redis->scan($cursor, "$prefix:*", 500);
        if ($keys) {
            foreach ($keys as $key) {
                check(str_starts_with($key, "$prefix:"), 'Unsafe cleanup');
            }
            $redis->unlink($keys);
        }
    } while ((int) $cursor !== 0);
}

$prefix = 'soak_'.bin2hex(random_bytes(12));
foreach ([
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'REDIS_CLIENT' => getenv('REDIS_CLIENT') ?: 'phpredis',
    'REDIS_PREFIX' => "$prefix:app:", 'HORIZON_PREFIX' => "$prefix:dashboard:",
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PORT' => '16381', 'REDIS_DB' => '0',
    'QUEUE_CONNECTION' => 'redis', 'CACHE_STORE' => 'array', 'ID_QUEUE_DASHBOARD' => 'true',
] as $key => $value) {
    $_ENV[$key] = $_SERVER[$key] = $value;
}

// Start each child before Laravel opens any Redis sockets.
$children = [];
foreach (['crash' => 1, 'producer' => PRODUCERS, 'worker' => CONSUMERS] as $role => $count) {
    for ($n = 0; $n < $count; $n++) {
        $pid = pcntl_fork();
        check($pid !== -1, 'Cannot fork');
        if ($pid === 0) {
            runProcess($role, $n, $prefix, $jobs);
            exit(0);
        }
        $children[$pid] = $role;
    }
}
[$audit, $queue] = connectApp($prefix);
$monitor = new Redis;
$monitor->connect('127.0.0.1', 16381);
awaitSignal(fn () => (int) $audit->get('ready') === count($children), 45);
$baseline = $peak = $monitor->info('memory')['used_memory'];
$start = hrtime(true);
dispatchJob($queue, $audit, 0);
$audit->set('reserved-probe', '1');
awaitSignal(fn () => $audit->get('probe-reserved'), 10);
$audit->set('go', '1');

$errors = [];
while ($children) {
    $pid = pcntl_waitpid(-1, $status, WNOHANG);
    if ($pid === 0) {
        $peak = max($peak, $monitor->info('memory')['used_memory']);
        usleep(100000);
        continue;
    }
    check(isset($children[$pid]), 'Unexpected child');
    $passed = $children[$pid] === 'crash'
        ? pcntl_wifsignaled($status) && pcntl_wtermsig($status) === SIGKILL
        : pcntl_wifexited($status) && pcntl_wexitstatus($status) === 0;
    if (! $passed) {
        $errors[] = $children[$pid];
    }
    unset($children[$pid]);
}

try {
    check(! $errors, 'Failed processes '.implode(',', $errors));
    $elapsed = (hrtime(true) - $start) / 1e9;
    $after = $monitor->info('memory')['used_memory'];
    $processes = array_map(fn ($entry) => json_decode($entry, true, flags: JSON_THROW_ON_ERROR), $audit->hgetall('processes'));
    ksort($processes);
    check(count($processes) === PRODUCERS + CONSUMERS, 'Missing account of child processes');
    $attempts = 0;
    foreach ($processes as $name => $process) {
        if (str_starts_with($name, 'worker-')) {
            check($process['final']['timers'] === 0, "Leaked Horizon timers in $name");
            $attempts += $process['count'];
        }
    }
    check($attempts === $jobs + intdiv($jobs, 5), 'Unexpected processed attempts');
    $means = auditHistory($audit, $queue, $jobs);
    echo json_encode([
        'client' => config('database.redis.client'), 'jobs' => $jobs,
        'lazy_events' => config('queue.connections.soak.lazy_events'),
        'pack_encrypted' => config('queue.connections.soak.pack_encrypted'),
        'reuse_pending' => config('id-queue.reuse_pending'),
        'dashboard_receipts' => config('queue.connections.soak.dashboard_receipts'),
        'encrypted' => intdiv($jobs, 2), 'released' => intdiv($jobs, 5), 'crashed_after_reserve' => 1,
        'delayed' => intdiv($jobs - 1, 17), 'elapsed_seconds' => round($elapsed, 3),
        'completed_per_second' => round($jobs / $elapsed, 1), 'processes' => $processes,
        'redis_peak_delta_bytes' => max($peak, $after) - $baseline, 'redis_after_delta_bytes' => $after - $baseline,
        'mean_dashboard_payload_bytes' => $means, 'history_checked' => $jobs, 'duplicate_or_missing' => 0,
        'queue_keys_remaining' => 0,
    ], JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT).PHP_EOL;
} finally {
    cleanup($monitor, $prefix);
}
