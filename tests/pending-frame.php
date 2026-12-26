<?php

declare(strict_types=1);

use IdQueue\PendingFrame;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Laravel\Horizon\Events\JobPending;

use function Orchestra\Testbench\container;

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

check(getenv('REDIS_PORT') === '16382' && isset($argv[1]), 'Use disposable Redis with the Horizon fixture');
chdir($argv[1]);
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

final class CopyProbe implements ShouldBeEncrypted
{
    public function __construct(public string $input) {}

    public function handle(): void {}
}

$prefix = 'copy_'.bin2hex(random_bytes(10));
foreach ([
    'REDIS_HOST' => '127.0.0.1',
    'REDIS_PREFIX' => "$prefix:queue:",
    'HORIZON_PREFIX' => "$prefix:dashboard:",
    'APP_KEY' => 'base64:'.base64_encode(random_bytes(32)),
    'QUEUE_CONNECTION' => 'redis',
    'CACHE_STORE' => 'array',
] as $key => $value) {
    $_SERVER[$key] = $_ENV[$key] = $value;
}
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
foreach (['default', 'horizon'] as $name) {
    $config = config("database.redis.$name");
    check($config['host'] === '127.0.0.1' && (int) $config['port'] === 16382 && empty($config['url']), 'Unexpected host');
}
check(config('database.redis.options.prefix') === "$prefix:queue:"
    && config('database.redis.horizon.options.prefix') === "$prefix:dashboard:", 'Unexpected prefixes');
config([
    'id-queue.dashboard' => true,
    'queue.connections.copy' => [
        'driver' => 'horizon-id', 'connection' => 'default', 'queue' => 'orders',
        'compress_encrypted' => true, 'codec' => 'zstd', 'mirror_bodies' => true,
    ],
]);
$app->register(\IdQueue\ServiceProvider::class);
$redis = app('redis')->connection();
$dashboard = app('redis')->connection('horizon');
$queue = app('queue')->connection('copy');
$key = $queue->getQueue(null);
$frame = null;
$mode = 'off';
$app['events']->listen(JobPending::class, function (JobPending $event) use (&$frame, &$mode, $prefix, $dashboard) {
    $id = $event->payload->id();
    $frame = $event->payload->frame();
    $eligible = ! in_array($mode, ['off', 'separate', 'large'], true);
    check($event->payload->pendingKey() === ($eligible ? "$prefix:dashboard:$id" : null), 'Unexpected copy eligibility for '.$mode);
    check($dashboard->hget($id, 'payload') === $frame, 'Wrong original pending frame');
    if ($mode === 'changed') {
        $dashboard->hset($id, 'payload', str_repeat('z', strlen($frame)));
    } elseif (in_array($mode, ['missing', 'wrongtype'], true)) {
        $dashboard->del($id);
        if ($mode === 'wrongtype') {
            $dashboard->set($id, 'changed by listener');
        }
    }
});

config(['queue.connections.sparse-copy' => ['sparse_attempts' => true, 'notify' => false] + config('queue.connections.copy')]);
foreach (['off', 'copy', 'changed', 'missing', 'wrongtype', 'separate', 'large', 'sparse'] as $mode) {
    $queue = app('queue')->connection($mode === 'sparse' ? 'sparse-copy' : 'copy');
    config(['id-queue.reuse_pending' => $mode !== 'off', 'horizon.use' => $mode === 'separate' ? 'another' : 'default']);
    $probe = new CopyProbe($mode === 'large' ? random_bytes(1100000) : str_repeat('catalog-item', 1024));
    $id = $queue->push($probe);
    $member = $redis->lindex($key, 0);
    check((bool) $redis->hexists("$key:attempts", $member) === ($mode !== 'sparse'), 'Unexpected initial counter');
    check((int) $redis->llen("$key:notify") === (int) ($mode !== 'sparse'), 'Unexpected pending-copy wake-up');
    check($queue->size() === 1 && $redis->hget("$key:bodies", $member) === $frame, 'Wrong queued frame for '.$mode);
    check($redis->hget("$key:mirror", $member) === $frame, 'Wrong mirrored frame');
    $dashboard->del($id);
    $job = $queue->pop();
    check(app('encrypter')->decrypt($job->payload()['data']['command']) === serialize($probe), 'Command changed');
    $job->fire();
    check($job->acknowledged && $queue->size() === 0, 'Unexpected retry, failed deletion or leaked job');
}

// The raw path may only use ordinary client prefix handling.
if ($redis->client() instanceof \Predis\Client) {
    $factory = $redis->client()->getCommandFactory();
    $prior = $factory->getProcessor();
    try {
        $factory->setProcessor(new \Predis\Command\Processor\KeyPrefixProcessor('tenant:'));
        check(PendingFrame::key($redis, 'ignored') === null, 'Custom tenant routing was bypassed');
    } finally {
        $factory->setProcessor($prior);
    }
}

// Exercise both cold and warm script responses. A write followed by an
// error must never cause the script (or a fallback enqueue) to run again.
$script = "-- $prefix\nredis.call('incr', KEYS[1]); return redis.call('llen', KEYS[1])";
try {
    foreach ([1, 2] as $expected) {
        try {
            PendingFrame::push($redis, $script, ['counter'], "$prefix:dashboard:ignored", []);
            throw new LogicException('Expected Redis error');
        } catch (Throwable $error) {
            check(str_contains($error->getMessage(), 'WRONGTYPE'), $error->getMessage());
        }
        check((int) $redis->get('counter') === $expected, 'Unexpected script replay');
    }
} finally {
    $redis->del('counter');
}
echo "PASS pending frame reuse, fallback, namespace isolation and write failure handling\n";
