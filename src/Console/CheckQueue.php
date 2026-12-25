<?php

declare(strict_types=1);

namespace IdQueue\Console;

use IdQueue\Codec;
use IdQueue\IdQueue;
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
            'cluster' => $queue->getConnection()->isCluster(),
            'migration' => $migration,
            'codecs' => array_values($codecs),
        ] + $state, JSON_THROW_ON_ERROR));

        return ($state['quarantine'] || $state['overdue_receipts']
            || ($check !== null && array_sum($state[$check]) !== 0)
            || ($check === 'id' && $state['receipts'])) ? self::FAILURE : self::SUCCESS;
    }
}
