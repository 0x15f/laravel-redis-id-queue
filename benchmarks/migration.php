<?php

declare(strict_types=1);

use IdQueue\Store;
use Illuminate\Redis\RedisManager;

use function Orchestra\Testbench\container;

function verify(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function node(int $port, string $run, string $role): Redis
{
    $redis = new Redis;
    $redis->connect('127.0.0.1', $port, 2);
    verify($redis->info('server')['run_id'] === $run && $redis->info('replication')['role'] === $role, 'Wrong node');

    return $redis;
}

function counters(Redis $admin, int $id): array
{
    $line = $admin->rawCommand('CLIENT', 'LIST', 'ID', (string) $id);
    verify((bool) preg_match('/tot-net-in=(\d+) tot-net-out=(\d+)/', $line, $bytes), 'Missing client');
    $info = $admin->info();
    verify($info['connected_slaves'] === 1, 'Replica offline');

    return [
        (int) $info['master_repl_offset'],
        (int) $bytes[1] + (int) $bytes[2],
        round(1e6 * ($info['used_cpu_user'] + $info['used_cpu_sys'])),
    ];
}

function cpu(): int
{
    $t = getrusage();

    return ($t['ru_utime.tv_sec'] + $t['ru_stime.tv_sec']) * 1000000 + $t['ru_utime.tv_usec'] + $t['ru_stime.tv_usec'];
}

function synced(Redis $replica, int $offset): void
{
    for ($i = 0; $i < 2000; $i++) {
        $info = $replica->info('replication');
        if ($info['master_link_status'] === 'up' && $info['slave_repl_offset'] >= $offset) {
            return;
        }
        usleep(1000);
    }
    throw new RuntimeException('Incomplete replication');
}

[, $source, $horizon, $masterId, $slaveId, $version, $repeat, $digest] = $argv;
$root = realpath($source);
verify($root && chdir($horizon), 'Missing test checkout');
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', $root.'/src/');
$app = container()->createApplication();
set_exception_handler(static function (Throwable $e): never {
    fwrite(STDERR, $e.PHP_EOL);
    exit(1);
});
verify(dirname((new ReflectionClass(Store::class))->getFileName()) === $root.'/src', 'Wrong Store');
$admin = node(16436, $masterId, 'master');
$replica = node(16437, $slaveId, 'slave');
$total = 1000; // Delayed and expired jobs per source.
foreach (['phpredis', 'predis'] as $transport) {
    $conn = (new RedisManager($app, $transport, ['default' => [
        'host' => '127.0.0.1', 'port' => 16436, 'prefix' => 'app_redis:',
    ]]))->connection();
    $client = $conn->client();
    $clientId = (int) ($client instanceof Redis ? $client->rawCommand('CLIENT', 'ID') : $client->executeRaw(['CLIENT', 'ID']));
    foreach ([1, 100, 1000] as $batch) {
        foreach ([false, true] as $withBodies) {
            $base = 'app_redis:idq:{orders}';
            $store = new Store($conn, 'idq:{orders}');
            verify($store->migrate(100, $batch, $withBodies) === [], 'Non-empty queue at warmup');
            $scores = $bodies = $attempts = $leases = $expected = $reply = [];
            for ($i = 0; $i < $total; $i += $batch) {
                $pairs = [];
                foreach (['delayed', 'reserved'] as $state) {
                    for ($n = $i; $n < $i + $batch; $n++) {
                        $id = $state[0].str_pad((string) $n, 21, '0', STR_PAD_LEFT);
                        $scores[$state][] = $n;
                        $scores[$state][] = $id;
                        $bodies[$id] = str_pad($id, 256, 'x');
                        $attempts[$id] = $state === 'reserved' ? 1 : 0;
                        if ($state === 'reserved') {
                            $leases[$id] = 'stale-token-'.$n;
                        }
                        $expected[] = $id;
                        if ($withBodies) {
                            $pairs[] = [$bodies[$id], $attempts[$id]];
                        }
                    }
                }
                $reply[] = $pairs;
            }
            $admin->hMSet("$base:bodies", $bodies);
            $admin->hMSet("$base:attempts", $attempts);
            $admin->hMSet("$base:leases", $leases);
            foreach ($scores as $state => $args) {
                verify($admin->zAdd("$base:$state", ...$args) === $total, 'Setup failed');
            }
            synced($replica, (int) $admin->info('replication')['master_repl_offset']);
            [$initial, $bytes, $redis] = counters($admin, $clientId);
            $calls = count($reply);
            $before = memory_get_usage();
            memory_reset_peak_usage();
            $php = cpu();
            $start = hrtime(true);
            for ($i = 0; $i < $calls; $i++) {
                verify($store->migrate($total, $batch, $withBodies) === $reply[$i], 'Unexpected migration reply');
            }
            $elapsed = (hrtime(true) - $start) / 1000;
            $php = cpu() - $php;
            $heap = memory_get_peak_usage() - $before;
            [$final, $endBytes, $endRedis] = counters($admin, $clientId);
            synced($replica, $final);
            foreach ([$admin, $replica] as $node) {
                verify($node->lRange($base, 0, -1) === $expected, 'Wrong ready order');
                verify($node->lRange("$base:notify", 0, -1) === array_fill(0, count($expected), '1'), 'Wrong signals');
                verify(! $node->exists("$base:leases", "$base:delayed", "$base:reserved"), 'Residual sorted set or lease');
                verify($node->hMGet("$base:bodies", $expected) === $bodies, 'Wrong bodies');
                verify(array_map('intval', $node->hMGet("$base:attempts", $expected)) === $attempts, 'Wrong attempts');
            }
            verify($admin->del($base, "$base:notify", "$base:bodies", "$base:attempts") === 4, 'Cleanup failed');
            $jobs = count($expected);
            echo json_encode(compact('version', 'digest', 'repeat', 'transport', 'batch', 'withBodies', 'calls', 'jobs') + [
                'replication_B' => ($final - $initial) / $jobs,
                'client_B' => ($endBytes - $bytes) / $jobs,
                'redis_us' => ($endRedis - $redis) / $jobs,
                'php_us' => $php / $jobs,
                'elapsed_us' => $elapsed / $jobs,
                'jobs_s' => $jobs * 1e6 / $elapsed,
                'peak_B' => $heap,
            ], JSON_THROW_ON_ERROR).PHP_EOL;
        }
    }
}
