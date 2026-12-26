<?php

declare(strict_types=1);

use IdQueue\Job;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;

use function Orchestra\Testbench\container;

function check(bool $ok, string $why): void
{
    if (! $ok) {
        throw new RuntimeException($why);
    }
}

$client = getenv('REDIS_CLIENT');
check(getenv('REDIS_PORT') === '16382' && in_array($client, ['phpredis', 'predis'], true)
    && isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php') && chdir($argv[1]),
    'Use disposable Redis and pass the Horizon fixture');
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class IdleProbeJob implements ShouldBeEncrypted
{
    public static array $handled = [];

    public function __construct(public string $text) {}

    public function tags(): array
    {
        return [];
    }

    public function handle(): void
    {
        self::$handled[] = $this->text;
    }
}

$prefix = 'idle_'.bin2hex(random_bytes(8));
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
config(['id-queue.dashboard' => true]);
$app->register(\IdQueue\ServiceProvider::class);

foreach (['redis-id', 'horizon-id'] as $driver) {
    $primary = "primary-$driver";
    $secondary = "secondary-$driver";
    $base = ['driver' => $driver, 'queue' => $primary, 'connection' => 'default', 'retry_after' => 60,
        'block_for' => null, 'compress_encrypted' => true, 'codec' => 'zstd'];
    config([
        "queue.connections.reader-$driver" => ['idle_probe' => true] + $base,
        "queue.connections.writer-$driver" => $base,
        "queue.connections.dual-$driver" => ['migration' => 'id', 'idle_probe' => true] + $base,
        "queue.connections.json-$driver" => ['migration' => 'legacy'] + $base,
    ]);
    $reader = app('queue')->connection("reader-$driver");
    $writer = app('queue')->connection("writer-$driver");
    $streaks = new ReflectionProperty($reader, 'idlePolls');
    $connection = $reader->getConnection();
    $store = new \IdQueue\Store($connection, $reader->getQueue($primary));
    if ($client === 'phpredis' || method_exists($connection->client()->getCommandFactory(), 'getProcessor')) {
        check($store->stillIdle(), 'Expected an eligible empty queue');
    }
    if ($client === 'predis' && method_exists($connection->client()->getCommandFactory(), 'getProcessor')) {
        $factory = $connection->client()->getCommandFactory();
        $processor = $factory->getProcessor();
        try {
            $factory->setProcessor(new class((string) $processor) extends \Predis\Command\Processor\KeyPrefixProcessor {});
            check(! $store->stillIdle(), 'Custom key processor bypassed ordinary polling');
        } finally {
            $factory->setProcessor($processor);
        }
    }
    foreach (range(1, 70) as $i) {
        check($reader->pop("tenant-$i") === null, 'Unexpected tenant backlog');
    }
    check(count($streaks->getValue($reader)) <= 64, 'Unbounded queue name retention');
    $long = str_repeat('x', 257);
    check($reader->pop($long) === null && ! isset($streaks->getValue($reader)[$long]), 'Retained a large queue name');
    $text = str_repeat("idle-$driver/é", 512);
    $message = new IdleProbeJob($text);
    $idle = static function () use ($reader): void {
        for ($i = 0; $i < 5; $i++) {
            check($reader->pop() === null, 'Unexpected work while idle');
        }
    };
    $deliver = static function ($job, string $id, string $name, int $attempt = 1) use ($text, $driver): void {
        check($job instanceof Job && $job->getJobId() === $id && $job->attempts() === $attempt
            && $job->getQueue() === $name, 'Incorrect reservation after idle polls');
        check(! str_starts_with($job->payload()['data']['command'], 'O:'), 'Expected an encrypted command');
        $job->fire();
        check($job->acknowledged && IdleProbeJob::$handled === [$text], 'Unexpected delivery after idle polls');
        IdleProbeJob::$handled = [];
        if ($driver === 'horizon-id') {
            $record = app(JobRepository::class)->getJobs([$id])->sole();
            check($record->status === 'completed' && json_decode($record->payload, true)['tags'] === [],
                'Missing completion or unexpected tags');
        }
    };

    Carbon::setTestNow($now = Carbon::now()->startOfSecond());
    try {
        // A different connection can publish without resetting the reader's idle state.
        $idle();
        $first = $writer->push($message);
        $second = $writer->push($message);
        $deliver($reader->pop(), $first, $primary);
        $deliver($reader->pop(), $second, $primary);
        check(! isset($streaks->getValue($reader)[$primary]), 'An active queue retained an idle hint');

        // Two empty polls followed by an arrival can repeatedly waste a
        // round trip. Throttle probing only on that particular queue.
        check($reader->pop() === null && $reader->pop() === null, 'Expected two empty polls');
        $id = $writer->push($message);
        $deliver($reader->pop(), $id, $primary);
        check($streaks->getValue($reader)[$primary] === -16, 'Immediate miss did not suppress probes');
        for ($i = 0; $i < 16; $i++) {
            check($reader->pop() === null, 'Cooldown returned unexpected work');
        }
        check($streaks->getValue($reader)[$primary] === 0, 'Cooldown did not expire');

        $idle();
        $scheduled = $writer->later(30, $message);
        $idle();
        Carbon::setTestNow($now->copy()->addSeconds(30));
        $deliver($reader->pop(), $scheduled, $primary);

        // The new worker must notice expiry without a ready-list update.
        $idle();
        $id = $writer->push($message);
        $old = $writer->pop();
        check($old && $old->getJobId() === $id && $old->attempts() === 1, 'Missing initial lease');
        $idle();
        Carbon::setTestNow($now->copy()->addSeconds(91));
        $live = $reader->pop();
        $old->delete();
        check(! $old->acknowledged && $reader->reservedSize() === 1, 'Stale worker removed a newer lease');
        $deliver($live, $id, $primary, 2);

        // A job can also become due between probes. There is no earlier
        // poll here to notice that a scheduled or reserved key appeared.
        $idle();
        $id = $writer->later(0, $message);
        $deliver($reader->pop(), $id, $primary);
        $idle();
        $id = $writer->push($message);
        $old = $writer->pop();
        Carbon::setTestNow($now->copy()->addSeconds(152));
        $deliver($reader->pop(), $id, $primary, 2);
        $old->delete();
        check(! $old->acknowledged, 'Expired lease was acknowledged twice');

        for ($i = 0; $i < 5; $i++) {
            check($reader->pop($primary, 0) === null && $reader->pop($secondary, 1) === null, 'Queues did not drain');
        }
        $id = $writer->push($message, '', $secondary);
        check($reader->pop($primary, 0) === null, 'Primary took a secondary job');
        $deliver($reader->pop($secondary, 1), $id, $secondary);
        $id = $writer->push($message);
        $deliver($reader->pop($primary, 0), $id, $primary);
        check(! $reader->size($primary) && ! $reader->size($secondary), 'Leaked queue state');

        // An empty ID queue never rules out a legacy job during rollout.
        $dual = app('queue')->connection("dual-$driver");
        for ($i = 0; $i < 5; $i++) {
            check($dual->pop() === null, 'Unexpected mixed-format backlog');
        }
        app('queue')->connection("json-$driver")->push($message);
        $legacy = $dual->pop();
        check($legacy && ! ($legacy instanceof Job), 'Idle reader skipped a legacy job');
        $legacy->fire();
        check(IdleProbeJob::$handled === [$text], 'Legacy handler lost its encrypted payload');
        IdleProbeJob::$handled = [];
        $id = $dual->push($message);
        $deliver($dual->pop(), $id, $primary);
        check(! $dual->size() && $dual->pop() === null, 'Mixed queue did not drain');
    } finally {
        Carbon::setTestNow();
    }
    echo "PASS $client $driver idle polling, encrypted delivery, expiry, secondary queues and legacy reads\n";
}
