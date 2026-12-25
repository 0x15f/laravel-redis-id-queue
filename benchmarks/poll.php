<?php

declare(strict_types=1);

use IdQueue\Store;
use Illuminate\Redis\RedisManager;

use function Orchestra\Testbench\container;

// See docs/Polling.md. Use an isolated Redis for the INFO counter deltas.
[$script, $source, $horizon, $client, $runId] = $argv;
$root = realpath($source);
if (! $root || ! is_file($root.'/src/Store.php') || ! chdir($horizon)
    || ! in_array($client, ['phpredis', 'predis'], true)) {
    throw new InvalidArgumentException('Pass the source, Horizon checkout, Redis client and run ID.');
}

$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', $root.'/src/');
$app = container()->createApplication();
$admin = new Redis;
$admin->connect('127.0.0.1', 16387, 2);
if ($admin->info('server')['run_id'] !== $runId) {
    throw new RuntimeException('Unexpected Redis instance.');
}
$redis = (new RedisManager($app, $client, ['default' => [
    'host' => '127.0.0.1', 'port' => 16387, 'prefix' => 'app_redis:',
]]))->connection();
$fast = method_exists(Store::class, 'poll');
$store = new Store($redis, 'idq:{orders}');
if ($store->counts() !== [0, 0, 0]) {
    throw new RuntimeException('Expected an empty test queue.');
}

function snapshot(Redis $redis): array
{
    $info = $redis->info();
    $cpu = getrusage();

    return [
        $info['total_net_input_bytes'] + $info['total_net_output_bytes'],
        $info['used_cpu_user'] + $info['used_cpu_sys'],
        $cpu['ru_utime.tv_sec'] + $cpu['ru_stime.tv_sec']
            + ($cpu['ru_utime.tv_usec'] + $cpu['ru_stime.tv_usec']) / 1e6,
        hrtime(true),
    ];
}

$body = str_repeat('a', 256);
$token = str_repeat('b', 32);
foreach (['idle', 'ready', 'due'] as $case) {
    $count = 500;
    for ($i = -50; $i < $count; $i++) {
        if ($i === 0) {
            $before = snapshot($admin);
        }
        $id = str_pad((string) $i, 32, '0');
        if ($case !== 'idle') {
            $store->push($id, $body, 0, $case === 'ready' ? null : 10);
        }
        $item = $fast ? $store->poll($token, 100, 10, 100, true)
            : ['migrated' => $store->migrate(10, 100, true)];
        if (isset($item['migrated'])) {
            $due = $item['migrated'];
            if ($due !== ($case === 'due' ? [[$body, 0]] : [])) {
                throw new RuntimeException('Unexpected migration.');
            }
            $item = $store->reserve($token, 100);
        }
        if ($case === 'idle') {
            if ($item !== null) {
                throw new RuntimeException('Unexpected ready job.');
            }
        } elseif ($item !== [$id, $body, 0] || ! $store->ack($id, $token)) {
            throw new RuntimeException('Lost job or wrong attempt count.');
        }
    }
    $after = snapshot($admin);
    if ($store->counts() !== [0, 0, 0]) {
        throw new RuntimeException('Queue did not drain.');
    }
    echo json_encode([
        'version' => $fast ? 'poll' : 'v0.3.0',
        'client' => $client,
        'case' => $case,
        'iterations' => $count,
        'bytes' => ($after[0] - $before[0]) / $count,
        'redis_cpu_us' => 1e6 * ($after[1] - $before[1]) / $count,
        'php_cpu_us' => 1e6 * ($after[2] - $before[2]) / $count,
        'ops_per_s' => 1e9 * $count / ($after[3] - $before[3]),
    ], JSON_THROW_ON_ERROR).PHP_EOL;
}
