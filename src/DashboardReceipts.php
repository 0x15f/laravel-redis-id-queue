<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Redis\Connections\Connection;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\JobPayload;
use LogicException;
use RuntimeException;
use Throwable;

/** Replay terminal dashboard writes only. Never dispatch a job or replay user listeners. */
final class DashboardReceipts
{
    public function __construct(
        private readonly Connection $redis,
        private readonly string $base,
    ) {
    }

    public static function header(Job $job): string
    {
        return json_encode([
            'connection' => $job->getConnectionName(),
            'queue' => $job->reservationQueue ?? $job->getQueue(),
            'attempts' => $job->attempts(),
            'failed' => $job->hasFailed(),
        ], JSON_THROW_ON_ERROR)."\n";
    }

    public function forget(string $id): void
    {
        Script::run($this->redis, <<<'LUA'
redis.call('zrem', KEYS[1], ARGV[1])
return redis.call('hdel', KEYS[2], ARGV[1])
LUA, 2, $this->base.':receipt-due', $this->base.':receipts', $id);
    }

    public function replay(int $limit, int $now): int
    {
        if ($limit < 1 || $limit > 1000) {
            throw new LogicException('Replay between 1 and 1000 receipts per call.');
        }

        $jobs = app(JobRepository::class);
        if (! $jobs instanceof DashboardRepository || config('id-queue.dashboard') !== true) {
            throw new LogicException('Dashboard recovery requires compact Horizon storage.');
        }

        // Lease only IDs. Fetch bodies one at a time to bound peak memory.
        $ids = Script::run($this->redis, <<<'LUA'
local ids = redis.call('zrangebyscore', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, id in ipairs(ids) do redis.call('zadd', KEYS[1], ARGV[1] + 60, id) end
return ids
LUA, 1, $this->base.':receipt-due', $now, $limit);

        $count = 0;
        foreach ($ids as $id) {
            try {
                $record = $this->redis->hget($this->base.':receipts', $id);
                if (! is_string($record)) {
                    // The original worker may have finished between claim and fetch.
                    if (is_numeric($this->redis->zscore($this->base.':receipt-due', $id))) {
                        throw new RuntimeException("Missing dashboard receipt for $id.");
                    }
                    continue;
                }
                $this->restore($jobs, $record);
                $this->forget($id);
                $count++;
            } catch (Throwable $e) {
                // A damaged receipt must not block later IDs. Retain it for the next pass.
                report($e);
            }
        }

        return $count;
    }

    private function restore(DashboardRepository $jobs, string $record): void
    {
        [$json, $body] = explode("\n", $record, 2);
        $meta = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
        $connection = $meta['connection'];
        $queue = $meta['queue'];
        if (config("queue.connections.$connection.driver") !== 'horizon-id') {
            throw new LogicException("Restore the horizon-id connection [$connection] before replay.");
        }

        $data = (new Codec('none'))->decode($body);
        $data['attempts'] = $meta['attempts'];
        $payload = new DashboardPayload(new JobPayload(json_encode($data, JSON_THROW_ON_ERROR)),
            $connection, $queue, $body);
        $tags = app(TagRepository::class);

        if ($meta['failed']) {
            $error = new RuntimeException('Recovered failed job after interrupted Horizon update. See worker logs for the original exception.');
            $jobs->failed($error, $connection, $queue, $payload);
            $jobs->reconcileRetry($payload, true);
            $tags->addTemporary(config('horizon.trim.failed', 2880), $payload->id(),
                array_map(fn ($tag) => 'failed:'.$tag, $payload->tags()));
            return;
        }

        $jobs->completed($payload, false, $payload->isSilenced());
        $jobs->reconcileRetry($payload, false);
        if ($tags->monitored($payload->tags())) {
            $jobs->remember($connection, $queue, $payload);
        }
    }
}
