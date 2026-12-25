<?php

namespace IdQueue\Compatibility;

use Illuminate\Queue\RedisQueue;
use Illuminate\Support\Collection;

/** Queue inspection for the two Redis layouts, including on Laravel 12. */
trait InspectsQueues
{
    private function legacyRedisKey(RedisQueue $legacy, $queue): string
    {
        return method_exists($legacy, 'getQueueRedisKey')
            ? $legacy->getQueueRedisKey($queue)
            : $legacy->getQueue($queue);
    }

    private function inspectLegacy($queue, string $state): Collection
    {
        $legacy = $this->legacy();
        if (method_exists($legacy, $state.'Jobs')) {
            return $legacy->{$state.'Jobs'}($queue);
        }

        $key = $this->legacyRedisKey($legacy, $queue);
        $redis = $legacy->getConnection();
        $bodies = $state === 'pending'
            ? $redis->lrange($key, 0, -1)
            : $redis->zrange($key.':'.$state, 0, -1);

        return collect($bodies)->map(fn ($body) => Framework::inspected($body, $this->name($queue)));
    }

    public function totalSize()
    {
        return $this->allQueueNames()->sum(fn ($name) => $this->size($name));
    }

    public function totalPendingSize()
    {
        return $this->allQueueNames()->sum(fn ($name) => $this->pendingSize($name));
    }

    public function totalDelayedSize()
    {
        return $this->allQueueNames()->sum(fn ($name) => $this->delayedSize($name));
    }

    public function totalReservedSize()
    {
        return $this->allQueueNames()->sum(fn ($name) => $this->reservedSize($name));
    }

    public function allPendingJobs(): Collection
    {
        return $this->allQueueNames()->flatMap(fn ($name) => $this->pendingJobs($name));
    }

    public function allDelayedJobs(): Collection
    {
        return $this->allQueueNames()->flatMap(fn ($name) => $this->delayedJobs($name));
    }

    public function allReservedJobs(): Collection
    {
        return $this->allQueueNames()->flatMap(fn ($name) => $this->reservedJobs($name));
    }
}
