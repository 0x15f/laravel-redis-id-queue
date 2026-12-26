<?php

declare(strict_types=1);

// Run via scripts/test.sh against an isolated loopback Redis.
// Pass --packed after the Horizon root to test IQ3 writes and rolling upgrades.
use IdQueue\Codec;
use IdQueue\DashboardReceipts;
use IdQueue\Job;
use IdQueue\Store;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Encryption\Encrypter;
use Illuminate\Queue\Console\RetryCommand;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use Illuminate\Support\Carbon;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Jobs\RetryFailedJob;
use Laravel\Horizon\RedisQueue as HorizonQueue;

use function Orchestra\Testbench\container;

function check(bool $ok, string $reason): void
{
    if (! $ok) {
        throw new RuntimeException($reason);
    }
    $GLOBALS['checks']++;
}

$checks = 0;
$packed = in_array('--packed', $argv, true);
$compact = in_array('--metadata', $argv, true);
$defaults = in_array('--defaults', $argv, true);
$layoutVersion = $defaults ? 5 : ($compact ? 4 : null);
$compressedVersion = $layoutVersion ?? ($packed ? 3 : 2);
$uncompressedVersion = $layoutVersion ?? ($packed ? 3 : 1);
check(isset($argv[1]) && is_file($argv[1].'/vendor/autoload.php'), 'Pass a Horizon checkout with Testbench');
check(getenv('REDIS_PORT') === '16382', 'Use disposable Redis on port 16382');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

// Neither job knows about compression, queue drivers or frame versions.
abstract class CatalogImport implements ShouldQueue
{
    public static array $processed = [];

    public function __construct(public string $products) {}

    public function handle(): void
    {
        self::$processed[] = $this->products;
    }
}

final class EncryptedImport extends CatalogImport implements ShouldBeEncrypted {}

final class ListenerImport extends CatalogImport
{
    public bool $shouldBeEncrypted = true;

    public function displayName(): string
    {
        return 'supplier:import';
    }
}

const PRODUCT = 'test-product-8912345';

function assertEncrypted(string|array $payload, CatalogImport $original): void
{
    if (is_string($payload)) {
        check(! str_contains($payload, PRODUCT), 'Product data visible in JSON');
        $payload = json_decode($payload, true, flags: JSON_THROW_ON_ERROR);
    }
    $command = $payload['data']['command'];
    check(! str_starts_with($command, 'O:') && ! str_contains($command, PRODUCT), 'Exposed plaintext command');
    check(app('encrypter')->decrypt($command) === serialize($original), 'Laravel could not recover the original job');
}

function assertFrame(string $body, CatalogImport $original, int $version): void
{
    check(str_starts_with($body, 'IQ'.chr($version)), "Expected ID frame version $version");
    check(! str_contains($body, PRODUCT), 'Product data visible in Redis');
    assertEncrypted((new Codec('none'))->decode($body), $original);
}

$prefix = 'transparent_'.bin2hex(random_bytes(8));
foreach ([
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)), 'QUEUE_CONNECTION' => 'redis',
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:", 'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}

$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $connection) {
    $config = config("database.redis.$connection");
    check($config['host'] === '127.0.0.1' && (int) $config['port'] === 16382 && empty($config['url']), 'Unsafe Redis target');
}
check(config('database.redis.options.prefix') === "$prefix:queue:" &&
    config('database.redis.horizon.options.prefix') === "$prefix:horizon:", 'Missing isolated prefixes');
config(['id-queue.dashboard' => true]);
$app->register(\IdQueue\ServiceProvider::class);
$jobs = app(JobRepository::class);
$redis = app('redis')->connection();
$dashboard = app('redis')->connection('horizon');
$client = config('database.redis.client');
$events = 0;
$app['events']->listen([JobQueueing::class, JobQueued::class], function ($event) use (&$events) {
    if ($event->job instanceof CatalogImport) {
        assertEncrypted($event->payload, $event->job);
        $events++;
    }
});

if ($packed) {
    // The minimum saving applies to the entire envelope, including uncompressed metadata.
    $codec = Codec::forConnection(['pack_encrypted' => true, 'compress_encrypted' => false]);
    $small = new EncryptedImport(PRODUCT);
    $payload = [
        'job' => 'Illuminate\Queue\CallQueuedHandler@call',
        'data' => ['commandName' => $small::class, 'command' => app('encrypter')->encrypt(serialize($small))],
    ];
    $frame = $codec->encode($payload);
    assertFrame($frame, $small, 3);
    check(strlen($frame) * 100 <= strlen(serialize($payload)) * 95, 'Packed frame did not meet savings threshold');
    $payload['metadata'] = str_repeat('x', 65536);
    assertFrame($codec->encode($payload), $small, 1);
}

$products = str_repeat(PRODUCT."\0\xff", 2048);
$probe = new EncryptedImport($products);
foreach (['redis-id', 'horizon-id'] as $driver) {
    $name = "secure-$driver";
    $horizon = $driver === 'horizon-id';
    $deploy = static function (array $options = []) use ($driver, $name, $horizon, $packed, $compact, $defaults): array {
        config(["queue.connections.$name" => $options + [
            'driver' => $driver, 'queue' => $name, 'connection' => 'default', 'migration' => 'id',
            'compact_metadata' => $compact,
            'compact_defaults' => $defaults,
            'compress_encrypted' => true, 'pack_encrypted' => $packed, 'lazy_events' => $packed, 'codec' => 'zstd', 'mirror_bodies' => true,
            'dashboard_receipts' => $horizon,
        ]]);
        $manager = clone app('queue');

        return [$manager, $manager->connection($name)];
    };

    foreach (['legacy', 'id', 'off'] as $mode) {
        [, $unbound] = $deploy(['migration' => $mode]);
        $unbound->setContainer(new \Illuminate\Container\Container);
        foreach ([$probe, new ListenerImport($products)] as $command) {
            foreach ([fn () => $unbound->push($command), fn () => $unbound->later(30, $command),
                fn () => $unbound->bulk([$command])] as $send) {
                try {
                    $send();
                    throw new RuntimeException('Missing encrypter silently accepted a protected job.');
                } catch (LogicException $e) {
                    check(str_contains($e->getMessage(), 'encrypter'), 'Missing encrypter must fail closed');
                }
            }
        }
    }
    try {
        $deploy(['retry_after' => null]);
        throw new RuntimeException('Implicitly enabled a finite reservation deadline');
    } catch (InvalidArgumentException $e) {
        check(str_contains($e->getMessage(), 'retry_after'), 'Null retry_after must fail closed');
    }

    // New readers must drain older frames without requiring a rewrite.
    [, $old] = $deploy(['compact_metadata' => false, 'compact_defaults' => false,
        'compress_encrypted' => false, 'pack_encrypted' => false]);
    $base = $old->getQueue($name);
    $old->push($probe);
    $original = $redis->hget("$base:bodies", $redis->lindex($base, 0));
    assertFrame($original, $probe, 1);
    [, $queue] = $deploy();
    $queue->pop()->fire();
    check(array_pop(CatalogImport::$processed) === $products, 'In-flight v1 payload failed');

    if ($packed) {
        [, $previous] = $deploy(['compact_metadata' => false, 'compact_defaults' => false, 'pack_encrypted' => false]);
        $id = $previous->push($probe);
        assertFrame($redis->hget("$base:bodies", $redis->lindex($base, 0)), $probe, 2);
        [, $queue] = $deploy();
        if ($horizon) {
            assertFrame($dashboard->hget($id, 'payload'), $probe, 2);
            assertEncrypted($jobs->getJobs([$id])->sole()->payload, $probe);
        }
        $queue->pop()->fire();
        check(array_pop(CatalogImport::$processed) === $products, 'In-flight v2 payload failed');
    }

    if ($compact || $defaults) {
        [, $previous] = $deploy(['compact_metadata' => false, 'compact_defaults' => false, 'pack_encrypted' => true]);
        $previous->push($probe);
        assertFrame($redis->hget("$base:bodies", $redis->lindex($base, 0)), $probe, 3);
        [, $queue] = $deploy();
        $queue->pop()->fire();
        check(array_pop(CatalogImport::$processed) === $products, 'In-flight v3 payload failed');

        // Context is supplied by Laravel itself, even with no custom payload hook.
        \Illuminate\Support\Facades\Context::add('trace', 'example');
        try {
            $queue->push($probe);
        } finally {
            \Illuminate\Support\Facades\Context::forget('trace');
        }
        $body = $redis->hget("$base:bodies", $redis->lindex($base, 0));
        assertFrame($body, $probe, $packed ? 3 : 2);
        $job = $queue->pop();
        check(isset($job->payload()['illuminate:log:context']), 'Context lost on layout fallback');
        $job->fire();
        check(array_pop(CatalogImport::$processed) === $products, 'Context fallback delivery failed');
    }

    foreach (['zstd', 'lz4', 'none'] as $codec) {
        [, $queue] = $deploy(['codec' => $codec]);
        foreach ([$probe, new ListenerImport($products)] as $command) {
            $id = $queue->push($command);
            $member = $redis->lindex($base, 0);
            $body = $redis->hget("$base:bodies", $member);
            $version = $codec === 'none' ? $uncompressedVersion : $compressedVersion;
            assertFrame($body, $command, $version);
            check($body === $redis->hget("$base:mirror", $member), 'Mirror differs from primary');
            check(Codec::compression($body) === $codec, 'Command codec changed');
            if ($codec !== 'none') {
                check(strlen($body) < strlen($original) / 2, 'Highly repetitive job did not shrink');
            }
            if ($horizon) {
                assertFrame($dashboard->hget($id, 'payload'), $command, $version);
            }
            [, $reader] = $deploy(['codec' => 'none', 'compress_encrypted' => false, 'pack_encrypted' => false,
                'compact_metadata' => false, 'compact_defaults' => false]);
            $job = $reader->pop();
            assertEncrypted($job->getRawBody(), $command);
            $job->release(0);
            $job = $reader->pop();
            check($job->attempts() === 2 && $job->getJobId() === $id, 'Release changed job identity or attempts');
            assertEncrypted($job->getReservedJob(), $command);
            $job->fire();
            check(array_pop(CatalogImport::$processed) === $products && ! $reader->size(), 'Delivery failed');
            if ($horizon) {
                $record = $jobs->getJobs([$id])->sole();
                check($record->status === 'completed', 'Horizon did not record completion');
                assertEncrypted($record->payload, $command);
            }
        }
    }

    // Packing the encrypted representation can save space without compressing the plaintext.
    // Exclusions keep the original command even when the field names are omitted.
    foreach ([
        [$probe, ['exclude_encrypted' => [EncryptedImport::class]], $layoutVersion ?? 1, 'none'],
        [new ListenerImport($products), ['exclude_encrypted' => ['supplier:import']], $layoutVersion ?? 1, 'none'],
        [$probe, ['exclude_encrypted' => [ListenerImport::class]], $compressedVersion, 'zstd'],
        [$probe, ['threshold' => 1_000_000], $uncompressedVersion, 'none'],
        [new EncryptedImport(PRODUCT), [], $uncompressedVersion, 'none'],
        [$probe, ['compress_encrypted' => false], $uncompressedVersion, 'none'],
        [new EncryptedImport(random_bytes(16384)), [], $uncompressedVersion, 'none'],
    ] as [$command, $options, $version, $expectedCodec]) {
        [, $queue] = $deploy($options);
        $id = $queue->push($command);
        $frame = $redis->hget("$base:bodies", $redis->lindex($base, 0));
        assertFrame($frame, $command, $version);
        check(Codec::compression($frame) === $expectedCodec, 'Unexpected inner codec');
        if ($horizon) {
            assertFrame($dashboard->hget($id, 'payload'), $command, $version);
        }
        $queue->pop()->fire();
        check(array_pop(CatalogImport::$processed) === $command->products, 'Excluded or small-gain command changed');
    }
    foreach ([
        ['pack_encrypted' => 'false'],
        ['lazy_events' => 'false'],
        ['lazy_dispatch' => 'false'],
        ['migration_window' => 'false'],
        ['lazy_migrations' => 'false'],
        ['compress_encrypted' => 'false'],
        ['exclude_encrypted' => [EncryptedImport::class => true]],
    ] as $bad) {
        try {
            $deploy($bad);
            throw new LogicException('Unsafe encryption configuration accepted');
        } catch (InvalidArgumentException) {
            check($queue->size() === 0, 'Invalid configuration changed queue membership');
        }
    }

    // Missing application keys are a deployment error, not corrupt job data.
    [, $queue] = $deploy();
    $id = $queue->push($probe);
    $member = $redis->lindex($base, 0);
    $body = $redis->hget("$base:bodies", $member);
    $originalKey = app('encrypter');
    $replacement = new Encrypter(random_bytes(32), 'AES-256-CBC');
    Carbon::setTestNow($now = Carbon::now());
    try {
        $app->instance('encrypter', $replacement);
        [, $reader] = $deploy();
        try {
            $reader->pop();
            throw new LogicException('Accepted a job without its application key');
        } catch (RuntimeException $error) {
            check(! str_contains($error->getMessage(), PRODUCT), 'Product data exposed in decoder error');
        }
        check($reader->delayedSize() === 1 && ! $reader->reservedSize() && ! $redis->hlen("$base:quarantine"),
            'Unavailable key must defer, not quarantine or lose the job');
        check($redis->hget("$base:bodies", $member) === $body && (int) $redis->hget("$base:attempts", $member) === 0,
            'Deferral changed job data or attempt count');
        $replacement->previousKeys([$originalKey->getKey()]);
        Carbon::setTestNow($now->copy()->addSeconds(61));
        $job = $reader->pop();
        check($job->getJobId() === $id && $job->attempts() === 1, 'Key rotation lost identity or consumed an attempt');
        assertEncrypted($job->getRawBody(), $probe);
        $job->fire();
        check(array_pop(CatalogImport::$processed) === $products, 'Previous key delivery failed');
    } finally {
        $app->instance('encrypter', $originalKey);
        Carbon::setTestNow();
    }

    if ($horizon) {
        // A listener can change tenants between decoding the migration
        // payload and reserving that same job. The old key must stop working.
        $wrongKey = new Encrypter(random_bytes(32), 'AES-256-CBC');
        $swap = true;
        $app['events']->listen(\Laravel\Horizon\Events\JobsMigrated::class,
            function ($event) use ($app, $wrongKey, &$swap) {
                if ($swap && $event->payloads->first() instanceof \IdQueue\DashboardPayload) {
                    $swap = false;
                    $app->instance('encrypter', $wrongKey);
                }
            });
        Carbon::setTestNow($now = Carbon::now());
        try {
            $id = $queue->later(0, $probe);
            try {
                $queue->pop();
                throw new LogicException('Reused an encrypted migration after tenant change');
            } catch (\Illuminate\Contracts\Encryption\DecryptException) {
                check(! $swap && $queue->delayedSize() === 1 && ! $queue->reservedSize(), 'Expected deferral');
            }
            $app->instance('encrypter', $originalKey);
            Carbon::setTestNow($now->copy()->addSeconds(61));
            $job = $queue->pop();
            check($job->getJobId() === $id && $job->attempts() === 1, 'Tenant change consumed an attempt');
            $job->fire();
            check(array_pop(CatalogImport::$processed) === $products, 'Recovery after tenant change failed');
        } finally {
            $swap = false;
            $app->instance('encrypter', $originalKey);
            Carbon::setTestNow();
        }

        // A same-length change must still pass through mirror repair.
        $before = null;
        $app['events']->listen(\Laravel\Horizon\Events\JobsMigrated::class,
            function ($event) use ($redis, $base, &$before) {
                if ($before === null && $event->payloads->first() instanceof \IdQueue\DashboardPayload) {
                    $member = $redis->lindex($base, 0);
                    $before = $redis->hget("$base:bodies", $member);
                    $broken = $before;
                    $broken[8] = chr(ord($broken[8]) ^ 1);
                    $redis->hset("$base:bodies", $member, $broken);
                }
            });
        $id = $queue->later(0, $probe);
        $job = $queue->pop();
        check(is_string($before) && $job->getJobId() === $id
            && $redis->hget("$base:bodies", $job->member) === $before, 'Migration bypassed mirror repair');
        $job->fire();
        check(array_pop(CatalogImport::$processed) === $products, 'Repair changed the command');
    }

    // Laravel queue:retry uses a stored JSON command and preserves the UUID.
    [$manager, $queue] = $deploy();
    $id = $queue->push($probe);
    $job = $queue->pop();
    $job->fail(new RuntimeException('intentional test failure'));
    assertEncrypted($job->getRawBody(), $probe);
    if ($horizon) {
        assertEncrypted($jobs->findFailed($id)->payload, $probe);
        assertFrame($dashboard->hget($id, 'payload'), $probe, $compressedVersion);
    }
    $retry = new class extends RetryCommand {
        public function retry(object $row): void
        {
            $this->retryJob($row);
        }
    };
    $retry->setLaravel($app);
    $originalManager = app('queue');
    $app->instance('queue', $manager);
    try {
        $retry->retry((object) ['connection' => $name, 'queue' => $name, 'payload' => $job->getRawBody()]);
    } finally {
        $app->instance('queue', $originalManager);
    }
    assertFrame($redis->hget("$base:bodies", $redis->lindex($base, 0)), $probe, $compressedVersion);
    $job = $queue->pop();
    check($job->getJobId() === $id && $job->attempts() === 1, 'Laravel retry identity changed');
    $job->fire();
    check(array_pop(CatalogImport::$processed) === $products, 'Laravel retry failed');

    if ($horizon) {
        // A failed ID job can be retried after rolling back writes to standard JSON.
        $failedId = $queue->push($probe);
        $queue->pop()->fail(new RuntimeException('intentional rollback test'));
        [$manager, $rollback] = $deploy(['migration' => 'legacy', 'compress_encrypted' => false, 'pack_encrypted' => false]);
        (new RetryFailedJob($failedId))->handle($manager, $jobs);
        assertEncrypted($redis->lindex("queues:$name", 0), $probe);
        $stock = new HorizonQueue(app('redis'), $name, 'default', 90);
        $stock->setConnectionName($name)->setContainer($app);
        $retry = $stock->pop();
        check(! $retry instanceof Job && $retry->payload()['retry_of'] === $failedId, 'Horizon retry linkage failed');
        $retry->fire();
        check(array_pop(CatalogImport::$processed) === $products && ! $rollback->size(), 'Rollback retry failed');

        // An existing compact record must be readable after reverting new dashboard writes to JSON.
        [, $queue] = $deploy(['dashboard_receipts' => false]);
        $id = $queue->push($probe);
        assertFrame($dashboard->hget($id, 'payload'), $probe, $compressedVersion);
        config(['id-queue.dashboard' => 'read']);
        try {
            [, $reader] = $deploy(['dashboard_receipts' => false, 'compress_encrypted' => false, 'pack_encrypted' => false]);
            assertEncrypted($jobs->getJobs([$id])->sole()->payload, $probe);
            $reader->pop()->fire();
            check(array_pop(CatalogImport::$processed) === $products, 'Reader-only switch interrupted delivery');
            assertEncrypted($jobs->getJobs([$id])->sole()->payload, $probe);
        } finally {
            config(['id-queue.dashboard' => true]);
        }

        // Simulate process termination immediately after acknowledgement.
        [, $queue] = $deploy();
        $id = $queue->push($probe);
        $job = $queue->pop();
        $store = new Store($redis, $base, true);
        check($store->ack($job->member, $job->token, DashboardReceipts::header($job), time() - 1), 'Missing receipt');
        $receipt = $redis->hget("$base:receipts", $job->member);
        check(! str_contains($receipt, PRODUCT), 'Receipt exposed plaintext');
        assertFrame(explode("\n", $receipt, 2)[1], $probe, $compressedVersion);
        $dashboard->del($id);
        check($queue->repairDashboard() === 1, 'Receipt repair failed');
        assertEncrypted($jobs->getJobs([$id])->sole()->payload, $probe);
    }
    check(! CatalogImport::$processed && ! $queue->size(), 'Unexpected duplicate handler or backlog');
    echo "PASS $client $driver IQ$compressedVersion transparent encrypted compression\n";
}
check($events > 0, 'Missing queue lifecycle events');
echo "PASS $checks checks\n";
