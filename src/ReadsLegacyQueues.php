<?php

namespace IdQueue;

use Illuminate\Queue\RedisQueue;
use InvalidArgumentException;
use LogicException;

/**
 * During a rolling migration Laravel keeps ownership of JSON reservations.
 * Each pop returns a job bound to the driver that owns its acknowledgement.
 */
trait ReadsLegacyQueues
{
    private ?RedisQueue $legacyQueue = null;
    private bool $writeLegacy = false;
    private bool $readLegacy = false;
    private array $nextLegacy = [];

    private function configureMigration(array $config): void
    {
        $mode = $config['migration'] ?? 'off';
        if (! in_array($mode, ['off', 'legacy', 'id'], true)) {
            throw new InvalidArgumentException('Queue migration must be off, legacy or id.');
        }
        $this->readLegacy = $mode !== 'off';
        $this->writeLegacy = $mode === 'legacy';
        $this->legacyQueue = null;
        if ($this->readLegacy && $this->blockFor !== null) {
            throw new InvalidArgumentException('Set block_for to null while reading both queue formats.');
        }
    }

    private function legacy(): RedisQueue
    {
        if (! $this->readLegacy) {
            throw new LogicException('Enable migration before accessing legacy queues.');
        }
        if ($this->legacyQueue === null) {
            $class = $this->horizon ? \IdQueue\Compatibility\LegacyHorizonQueue::class : RedisQueue::class;
            $queue = new $class($this->redis, $this->default, $this->connection, $this->retryAfter,
                null, $this->dispatchAfterCommit, $this->migrationBatchSize);
            $queue->setConnectionName($this->getConnectionName());
            $queue->setContainer($this->container);
            $queue->setConfig(['driver' => 'redis'] + $this->getConfig());
            $this->legacyQueue = $queue;
        }

        return $this->legacyQueue;
    }

    private function popEither($queue, $index)
    {
        $name = $this->name($queue);
        $legacyFirst = $this->nextLegacy[$name] ?? true;
        $this->nextLegacy[$name] = ! $legacyFirst;

        return $legacyFirst
            ? $this->legacy()->pop($queue, $index) ?? $this->popId($queue, $index)
            : $this->popId($queue, $index) ?? $this->legacy()->pop($queue, $index);
    }

    /** Counts are a point-in-time diagnostic. Stop old writers before checking for drain. */
    public function migrationCounts($queue = null): array
    {
        $legacy = $this->legacy();
        $legacyStore = new Store($this->getConnection(), $this->legacyRedisKey($legacy, $queue));
        $legacyCounts = $legacyStore->counts();
        [$ready, $delayed, $reserved] = $this->store($queue)->counts();

        return [
            'legacy' => array_combine(['ready', 'delayed', 'reserved'], $legacyCounts),
            'id' => compact('ready', 'delayed', 'reserved'),
        ];
    }

    public function diagnostics($queue = null): array
    {
        $base = $this->getQueue($queue);
        $counts = $this->readLegacy
            ? $this->migrationCounts($queue)
            : ['id' => array_combine(['ready', 'delayed', 'reserved'], $this->store($queue)->counts())];

        [$quarantine, $receipts, $overdue] = Script::run($this->getConnection(), <<<'LUA'
return {redis.call('hlen', KEYS[1]), redis.call('hlen', KEYS[2]), redis.call('zcount', KEYS[3], '-inf', ARGV[1])}
LUA, 3, $base.':quarantine', $base.':receipts', $base.':receipt-due', $this->currentTime());

        return $counts + ['quarantine' => $quarantine, 'receipts' => $receipts, 'overdue_receipts' => $overdue];
    }

    public function pendingSize($queue = null)
    {
        return parent::pendingSize($queue) + ($this->readLegacy ? $this->legacy()->pendingSize($queue) : 0);
    }

    public function delayedSize($queue = null)
    {
        return parent::delayedSize($queue) + ($this->readLegacy ? $this->legacy()->delayedSize($queue) : 0);
    }

    public function reservedSize($queue = null)
    {
        return parent::reservedSize($queue) + ($this->readLegacy ? $this->legacy()->reservedSize($queue) : 0);
    }
}
