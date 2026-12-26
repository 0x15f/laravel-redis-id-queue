<?php

namespace IdQueue;

use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\UpdateJobMetrics;
use Laravel\Horizon\LuaScripts;
use Laravel\Horizon\Repositories\RedisMetricsRepository;
use Laravel\Horizon\Stopwatch;
use WeakMap;

/** Update both counters in one round trip with Horizon's weighted average. */
final class HorizonMetrics extends UpdateJobMetrics
{
    // SHA-256 of LuaScripts::updateMetrics() in Horizon v5.52.0. Prefer the
    // installed listener if upstream changes the fields or averaging logic.
    private const UPSTREAM = '090ce1d7bb45e68a2963d1d50cda335a485122393b55b674ebbafad0b63ace30';

    // Treat a missing throughput as zero in the atomic script. This avoids
    // two HSETNX calls per completion. Keep SADD even for existing counters
    // so a cleared index is rebuilt independently of the two hashes.
    public const UPDATE = <<<'LUA'
local elapsed = tonumber(ARGV[1])
local function update(key, index)
    local hash = redis.call('hmget', key, 'throughput', 'runtime')
    local previous = hash[1] or 0
    local throughput = previous + 1
    local runtime = elapsed
    if hash[2] then
        runtime = ((previous * tonumber(hash[2])) + elapsed) / throughput
    end
    redis.call('sadd', index, key)
    redis.call('hmset', key, 'throughput', throughput, 'runtime', runtime)
end
update(KEYS[1], KEYS[2])
update(KEYS[3], KEYS[4])
return 1
LUA;

    /** @var WeakMap<JobDeleted, true>|null */
    private static ?WeakMap $recorded = null;

    private static function compatible(): bool
    {
        static $compatible;

        return $compatible ??= is_callable([LuaScripts::class, 'updateMetrics'])
            && hash('sha256', LuaScripts::updateMetrics()) === self::UPSTREAM;
    }

    /** @internal */
    public function canCombine(DashboardRepository $jobs): bool
    {
        return self::compatible() && $this->watch::class === Stopwatch::class
            && $this->metrics::class === RedisMetricsRepository::class && $this->metrics->redis === $jobs->redis;
    }

    /** @internal */
    public function sample(JobDeleted $event): array
    {
        return ['queue:'.$event->job->getQueue(), 'job:'.$event->payload->displayName(),
            str_replace(',', '.', (string) ($this->watch->check($event->payload->id()) ?: 0))];
    }

    /** @internal Suppress only the next listener for this exact event. */
    public function recorded(JobDeleted $event): void
    {
        self::$recorded ??= new WeakMap;
        self::$recorded[$event] = true;
    }

    public function handle(JobDeleted $event)
    {
        if (isset(self::$recorded[$event])) {
            unset(self::$recorded[$event]);
            $this->watch->forget($event->payload->id());

            return;
        }

        if (! self::compatible() || ! $event->job instanceof Job || $this->metrics::class !== RedisMetricsRepository::class) {
            return parent::handle($event);
        }

        if ($event->job->hasFailed()) {
            return;
        }

        $id = $event->payload->id();
        $elapsed = $this->watch->check($id) ?: 0;

        Script::run($this->metrics->connection(), self::UPDATE, 4,
            'queue:'.$event->job->getQueue(), 'measured_queues',
            'job:'.$event->payload->displayName(), 'measured_jobs',
            str_replace(',', '.', (string) $elapsed)
        );

        $this->watch->forget($id);
    }
}
