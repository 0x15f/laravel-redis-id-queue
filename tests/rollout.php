<?php

declare(strict_types=1);

use IdQueue\Rollout;
use Illuminate\Config\Repository;
use Illuminate\Queue\QueueManager;

use function Orchestra\Testbench\container;

require $argv[1].'/vendor/autoload.php';
chdir($argv[1]);
require_once __DIR__.'/../src/Rollout.php';

function check(bool $ok, string $label): void
{
    if (! $ok) {
        throw new RuntimeException($label);
    }
}

$app = container()->createApplication();
$manager = new QueueManager($app);
$base = [
    'redis' => ['driver' => 'redis', 'queue' => '{orders}', 'connection' => 'jobs',
        'after_commit' => true, 'retry_after' => 180, 'block_for' => 5, 'migration_batch_size' => -1],
    'second' => ['driver' => 'redis', 'codec' => 'lz4', 'compress_encrypted' => false, 'pack_encrypted' => false,
        'compact_metadata' => false, 'compact_defaults' => false, 'sparse_attempts' => false,
        'lazy_events' => false, 'lazy_dispatch' => false,
        'block_for' => 0, 'notify' => true, 'idle_probe' => false, 'migration_window' => false, 'lazy_migrations' => false],
    'external' => ['driver' => 'sqs'],
    'fallback' => ['driver' => 'failover', 'connections' => ['redis', 'external']],
];

function applyToQueues(array $changes, bool $horizon = true): Repository
{
    global $base, $manager;

    $options = $changes + require __DIR__.'/../config/id-queue.php';
    $config = new Repository(['queue' => ['connections' => $base], 'id-queue' => $options]);
    Rollout::apply($config, $manager, $horizon);

    return $config;
}

check(applyToQueues([])->get('queue.connections') === $base, 'Installation modified existing queues');
$polling = applyToQueues(['mode' => 'id', 'notify' => false]);
check($polling->get('queue.connections.redis.notify') === false && $polling->get('queue.connections.second.notify') === true,
    'Notification setting ignored connection override');
Rollout::apply($polling, $manager, true);
check($polling->get('queue.connections.redis.notify') === false, 'Cached boot lost polling setting');
foreach (['legacy' => 'read', 'id' => true, 'only' => true] as $mode => $dashboard) {
    foreach ([false, true] as $horizon) {
        $config = applyToQueues(['mode' => $mode, 'compress_encrypted' => true, 'pack_encrypted' => true,
            'compact_metadata' => true, 'compact_defaults' => true, 'sparse_attempts' => true,
            'lazy_events' => true, 'lazy_dispatch' => true,
            'migration_window' => true, 'lazy_migrations' => true, 'idle_probe' => true], $horizon);
        $first = $config->get('queue.connections.redis');
        $second = $config->get('queue.connections.second');
        check($first['driver'] === ($horizon ? 'horizon-id' : 'redis-id'), 'Driver mismatch');
        check($first['queue'] === '{orders}' && $first['connection'] === 'jobs' &&
            $first['after_commit'] && $first['retry_after'] === 180, 'Changed queue routing');
        check($first['codec'] === 'zstd' && $first['required_codecs'] === ['zstd'] &&
            $first['compress_encrypted'], 'Zstd defaults');
        check($first['lazy_events'] && ! $second['lazy_events'], 'Lazy events override');
        check($first['lazy_dispatch'] && ! $second['lazy_dispatch'], 'Lazy dispatch override');
        check($first['migration_window'] && ! $second['migration_window'], 'Migration window override');
        check($first['lazy_migrations'] && ! $second['lazy_migrations'], 'Lazy migrations override');
        check($first['sparse_attempts'] && ! $second['sparse_attempts'], 'Sparse attempts override');
        check($first['pack_encrypted'] && ! $second['pack_encrypted'], 'Packed command override');
        check($first['compact_metadata'] === true && $second['compact_metadata'] === false, 'Compact metadata override');
        check($first['compact_defaults'] === true && $second['compact_defaults'] === false, 'Compact defaults override');
        check($first['block_for'] === ($mode === 'only' ? 5 : null), 'Blocking policy');
        check($first['notify'] === true, 'Wake-ups must be enabled by default');
        check($first['idle_probe'] && ! $second['idle_probe'], 'Idle probe override');
        check($first['migration'] === ($mode === 'only' ? 'off' : $mode), 'Migration mode');
        check(! $second['compress_encrypted'] && $second['codec'] === 'lz4' && $second['block_for'] === null, 'Overrides');
        check($config->get('queue.connections.external') === $base['external'] &&
            $config->get('queue.connections.fallback') === $base['fallback'], 'Changed another driver');
        check($config->get('id-queue.dashboard') === $dashboard, 'Dashboard transition');
        $cached = $config->all();
        Rollout::apply($config, $manager, $horizon);
        check($cached === $config->all(), 'Cached boot must be idempotent');
    }
}
$config = applyToQueues(['mode' => 'id', 'connections' => 'redis', 'dashboard' => 'read']);
check($config->get('queue.connections.redis.lazy_events') === false, 'Lazy events must be opt-in');
check($config->get('queue.connections.redis.idle_probe') === false, 'Idle probes must be opt-in');
check($config->get('queue.connections.redis.lazy_dispatch') === false, 'Lazy dispatch must be opt-in');
check($config->get('queue.connections.redis.migration_window') === false, 'Migration window must be opt-in');
check($config->get('queue.connections.redis.lazy_migrations') === false, 'Lazy migrations must be opt-in');
check($config->get('queue.connections.redis.sparse_attempts') === false, 'Sparse attempts must be opt-in');
check($config->get('queue.connections.redis.pack_encrypted') === false, 'Packing must be opt-in');
check($config->get('queue.connections.redis.compact_metadata') === false, 'Compact metadata must be opt-in');
check($config->get('queue.connections.redis.compact_defaults') === false, 'Compact defaults must be opt-in');
check($config->get('queue.connections.second') === $base['second'], 'Ignored connection filter');
check($config->get('id-queue.dashboard') === 'read', 'Ignored explicit dashboard setting');
foreach ([['mode' => 'typo'], ['mode' => 'id', 'connections' => 'missing'],
    ['mode' => 'legacy', 'connections' => 'external']] as $invalid) {
    try {
        applyToQueues($invalid);
        throw new RuntimeException('Accepted invalid rollout options');
    } catch (InvalidArgumentException) {
    }
}
echo "PASS application-wide rollout, config cache, explicit overrides, stock drivers and rollback\n";
