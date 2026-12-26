<?php

declare(strict_types=1);

namespace IdQueue\Console;

use IdQueue\Compatibility\Framework;
use IdQueue\Codec;
use IdQueue\IdQueue;
use IdQueue\PackedCommand;
use IdQueue\ServiceProvider;
use Illuminate\Console\Command;
use Illuminate\Queue\QueueManager;
use InvalidArgumentException;

final class CheckQueue extends Command
{
    protected $signature = 'id-queue:check {connection} {--queue=} {--require-empty= : Require legacy or id to be drained}';

    protected $description = 'Check an ID queue connection, codecs and migration backlog without reserving jobs';

    public function handle(QueueManager $queues): int
    {
        $name = $this->argument('connection');
        $queue = $queues->connection($name);
        if (! $queue instanceof IdQueue) {
            throw new InvalidArgumentException('Choose a redis-id or horizon-id queue connection.');
        }

        $config = $queue->getConfig();
        $driver = $config['driver'];
        $migration = $config['migration'] ?? 'off';
        $check = $this->option('require-empty');
        if ($check !== null && ($migration === 'off' || ! in_array($check, ['legacy', 'id'], true))) {
            throw new InvalidArgumentException('Use --require-empty=legacy or --require-empty=id in dual-read mode.');
        }

        $codecs = array_unique(array_merge([$config['codec'] ?? 'zstd'], $config['required_codecs'] ?? []));
        Codec::assertAvailable($codecs);
        $packable = null;
        if (($config['compress_encrypted'] ?? false) || ($config['pack_encrypted'] ?? false)) {
            $cipher = app(\Illuminate\Contracts\Encryption\Encrypter::class);
            $probe = random_bytes(32);
            $encrypted = $cipher->encrypt($probe, false);
            $packable = PackedCommand::pack($encrypted) !== null;
            if ($cipher->decrypt($encrypted, false) !== $probe) {
                throw new \RuntimeException('Laravel encrypter round trip failed.');
            }
        }
        if ($driver === 'horizon-id' && config('id-queue.dashboard')) {
            $dashboard = app('redis')->connection('horizon');
            ServiceProvider::validateTransport($dashboard, true);
            $dashboard->zcard('pending_jobs');
        }

        $target = $this->option('queue') ?: $config['queue'] ?? 'default';
        $state = $queue->diagnostics($target);
        $this->line(json_encode([
            'connection' => $name,
            'queue' => $target,
            'cluster' => Framework::isCluster($queue->getConnection()),
            'migration' => $migration,
            'driver' => $driver,
            'dashboard' => $driver === 'horizon-id' ? config('id-queue.dashboard') : false,
            'readable_frame_versions' => [1, 2, 3, 4, 5],
            'packable_envelope' => $packable,
            'lazy_events' => $driver === 'horizon-id' && PHP_VERSION_ID >= 80400 && ($config['lazy_events'] ?? false),
            'lazy_migrations' => $driver === 'horizon-id' && PHP_VERSION_ID >= 80400 && ($config['lazy_migrations'] ?? false),
            'lazy_dispatch' => $queue->usesLazyDispatch(),
            'migration_window' => $driver === 'horizon-id' && ($config['migration_window'] ?? false),
            'pack_encrypted' => $config['pack_encrypted'] ?? false,
            'compact_metadata' => $config['compact_metadata'] ?? false,
            'compact_defaults' => $config['compact_defaults'] ?? false,
            'compress_encrypted' => $config['compress_encrypted'] ?? false,
            'retry_after' => $config['retry_after'] ?? 90,
            'notify' => $config['notify'] ?? true,
            'idle_probe' => ($config['block_for'] ?? null) === null && ($config['idle_probe'] ?? false),
            'block_for' => $config['block_for'] ?? null,
            'codecs' => array_values($codecs),
        ] + $state, JSON_THROW_ON_ERROR));

        return ($state['quarantine'] || $state['overdue_receipts']
            || ($check !== null && array_sum($state[$check]) !== 0)
            || ($check === 'id' && $state['receipts'])) ? self::FAILURE : self::SUCCESS;
    }
}
