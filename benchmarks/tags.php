<?php

declare(strict_types=1);

use IdQueue\HorizonTags;
use Illuminate\Redis\RedisManager;

use function Orchestra\Testbench\container;

[$script, $source, $horizon, $client, $runId, $variant, $repeat] = $argv;
$root = realpath($source);
if (! $root || ! is_file($root.'/src/HorizonTags.php') || ! chdir($horizon)
    || ! in_array($client, ['phpredis', 'predis'], true)) {
    throw new InvalidArgumentException('Pass the source, Horizon checkout, Redis client, Redis run ID, variant and repetition.');
}

$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', $root.'/src/');
require_once __DIR__.'/RedisMeter.php';
$app = container()->createApplication();
$meter = new RedisMeter('127.0.0.1', 16416);
if ($meter->snapshot()['run_id'] !== $runId) {
    throw new RuntimeException('Unexpected Redis instance.');
}

$prefix = bin2hex(random_bytes(8)).':';
$manager = new RedisManager($app, $client, ['options' => ['prefix' => $prefix], 'horizon' => [
    'host' => '127.0.0.1', 'port' => 16416,
]]);
$repository = new HorizonTags($manager);
$redis = $manager->connection('horizon');
$admin = new Redis;
$admin->connect('127.0.0.1', 16416, 2);

function cpu(): int
{
    $usage = getrusage();

    return ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec']) * 1_000_000
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

$queries = ['hit' => 'product:000000', 9 => 'product:missing', 'copy' => 'product:000000'];
$first = in_array('--first', $argv, true);
$cases = $first ? [0 => 1] : [
    0 => 1000, 1 => 1000, 16 => 800, 64 => 800,
    256 => 400, 4096 => 100, 65536 => 16, 131072 => 8,
];
try {
    foreach ($cases as $n => $iterations) {
        $redis->del('monitoring');
        for ($i = 0; $i < $n; $i += 500) {
            $batch = [];
            for ($j = $i; $j < min($i + 500, $n); ++$j) {
                $batch[] = sprintf('product:%06d', $j);
            }
            $redis->sadd('monitoring', ...$batch);
        }
        if ($admin->scard($prefix.'monitoring') !== $n) {
            throw new RuntimeException('Unexpected Redis prefix or monitored count.');
        }
        $expected = $n === 0 ? [] : array_diff_key($queries, [9 => true]);
        for ($i = 0; ! $first && $i < 3; $i++) {
            if ($repository->monitored($queries) !== $expected) {
                throw new RuntimeException('Unexpected monitoring change.');
            }
        }
        $before = $meter->snapshot();
        $php = cpu();
        $start = memory_get_usage();
        memory_reset_peak_usage();
        $time = hrtime(true);
        for ($i = 0; $i < $iterations; $i++) {
            if ($repository->monitored($queries) !== $expected) {
                throw new RuntimeException('Unexpected monitoring result.');
            }
        }
        $elapsed = hrtime(true) - $time;
        $peak = memory_get_peak_usage() - $start;
        $cpu = cpu() - $php;
        $delta = RedisMeter::delta($before, $meter->snapshot());
        echo json_encode([
            'variant' => $variant, 'repeat' => (int) $repeat, 'client' => $client, 'set_size' => $n,
            'calls' => $iterations, 'calls_s' => $iterations * 1e9 / $elapsed, 'php_peak_B' => $peak,
            'php_us' => $cpu / $iterations, 'redis_us' => $delta['cpu_us'] / $iterations,
            'traffic_B' => $delta['total_bytes'] / $iterations,
            'source_sha256' => hash_file('sha256', $root.'/src/HorizonTags.php'),
        ], JSON_THROW_ON_ERROR).PHP_EOL;
    }
} finally {
    $redis->del('monitoring');
}
