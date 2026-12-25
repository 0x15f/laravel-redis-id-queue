<?php

declare(strict_types=1);

// Run via scripts/test.sh with an isolated loopback Redis.
use IdQueue\Codec;
use Illuminate\Contracts\Encryption\Encrypter;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;
use Laravel\Horizon\Contracts\JobRepository;

use function Orchestra\Testbench\container;

verify(getenv('REDIS_PORT') === '16382' && isset($argv[1]), 'Pass the Horizon checkout and use disposable Redis');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class ImportProducts implements ShouldQueue, ShouldBeEncrypted
{
    use Queueable;

    public static array $received = [];

    public array|string $rows;

    public function __construct(array $rows, bool $compress = false)
    {
        $this->rows = $compress ? (new Codec('zstd'))->encode(['rows' => $rows]) : $rows;
    }

    public function handle(): void
    {
        $rows = is_array($this->rows) ? $this->rows : (new Codec)->decode($this->rows)['rows'];
        self::$received[] = $rows;
    }
}

function verify(bool $condition, string $label): void
{
    if (! $condition) {
        throw new RuntimeException($label);
    }
}

$prefix = 'encrypted_check_'.bin2hex(random_bytes(8));
$client = getenv('REDIS_CLIENT') ?: 'phpredis';
foreach ([
    'APP_NAME' => 'idq-test', 'APP_ENV' => 'testing',
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
    'ID_QUEUE_DASHBOARD' => 'true',
    'REDIS_HOST' => '127.0.0.1', 'REDIS_PORT' => '16382', 'REDIS_DB' => '0',
    'REDIS_CLIENT' => $client, 'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:horizon:", 'CACHE_STORE' => 'array',
    'QUEUE_CONNECTION' => 'redis', 'LOG_CHANNEL' => 'stderr',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
config(['id-queue.dashboard' => true]);
$app->register(\IdQueue\ServiceProvider::class);
set_exception_handler(function (Throwable $error) {
    fwrite(STDERR, $error.PHP_EOL);
    exit(1);
});
verify(config('database.redis.default.host') === '127.0.0.1' &&
    (int) config('database.redis.default.port') === 16382 &&
    empty(config('database.redis.default.url')) &&
    config('database.redis.options.prefix') === "$prefix:queue:" &&
    config('horizon.prefix') === "$prefix:horizon:", 'Use the isolated test app and local Redis only.');
verify($app->bound(Encrypter::class), 'Laravel encrypter required');
Codec::assertAvailable(['zstd']);
$jobs = app(JobRepository::class);
$dash = app('redis')->connection('horizon');
$redis = app('redis')->connection('default');
$codec = new Codec;
$marker = 'test-catalog-product-';
$rows = [];
for ($i = 0; $i < 600; $i++) {
    $rows[] = ['sku' => $marker.$i, 'price' => ($i * 311) % 9997, 'category' => 'clothes-'.($i%9)];
}
echo "Client $client, ".strlen(json_encode($rows))." bytes as JSON, ".count($rows)." products\n";
foreach (['legacy', 'id'] as $mode) {
    $name = "catalog-$mode";
    config(["queue.connections.$name" => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => $name,
        'migration' => $mode, 'required_codecs' => ['zstd'], 'codec' => 'zstd',
        'mirror_bodies' => true, 'dashboard_receipts' => true,
    ]]);
    $q = app('queue')->connection($name);
    foreach ([false, true] as $compressed) {
        $probe = new ImportProducts($rows, $compressed);
        if ($compressed) {
            verify(Codec::compression($probe->rows) === 'zstd', 'Expected Zstd');
        }
        $id = $q->push($probe);
        $base = $q->getQueue($name);
        $queueBody = $mode === 'id'
            ? $redis->hget($base.':bodies', $redis->lindex($base, 0))
            : $redis->lindex('queues:'.$name, 0);
        $horizonBody = $dash->hget($id, 'payload');
        $command = null;
        foreach ([$queueBody, $horizonBody] as $body) {
            verify(! str_contains($body, $marker), 'Plaintext visible in storage');
            $envelope = $mode === 'id' ? $codec->decode($body) : json_decode($body, true, flags: JSON_THROW_ON_ERROR);
            $encrypted = $envelope['data']['command'];
            verify(! str_starts_with($encrypted, 'O:') && app(Encrypter::class)->decrypt($encrypted) === serialize($probe), 'Wrong encrypted job');
            verify($command === null || $command === $encrypted, 'Queue and dashboard differ');
            $command = $encrypted;
        }
        $job = $q->pop();
        verify($job->getJobId() === $id, 'Wrong job ID');
        $job->release(0);
        $job = $q->pop();
        verify($job->attempts() === 2, 'Missing release');
        $job->fire();
        $record = $jobs->getJobs([$id])->sole();
        verify($record->status === 'completed' && json_decode($record->payload, true)['data']['command'] === $command, 'Horizon completion');
        verify(! str_contains($record->payload, $marker), 'Plaintext in Horizon API');
        verify(end(ImportProducts::$received) === $rows && $q->size() === 0, 'Delivery failed');
        printf("%s %s command=%d queue=%d dashboard=%d\n", $mode, $compressed ? 'zstd' : 'original', strlen($command),strlen($queueBody),strlen($horizonBody));
    }
}
verify(count(ImportProducts::$received) === 4, 'Lost or duplicated delivery');
echo "PASS Laravel encryption, original and compressed fields, release, retry, delivery and Horizon storage\n";
