<?php

namespace IdQueue;

use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\UpdateJobMetrics;
use Laravel\Horizon\LuaScripts;
use Laravel\Horizon\Repositories\RedisMetricsRepository;

/** Update both counters in one round trip using Horizon's own averaging logic. */
final class HorizonMetrics extends UpdateJobMetrics
{
    public function handle(JobDeleted $event)
    {
        if (! $event->job instanceof Job || $this->metrics::class !== RedisMetricsRepository::class) {
            return parent::handle($event);
        }

        if ($event->job->hasFailed()) {
            return;
        }

        $id = $event->payload->id();
        $elapsed = $this->watch->check($id) ?: 0;
        static $script;
        $script ??= "local function update(KEYS)\n".LuaScripts::updateMetrics()."\nend\n".
            "update({KEYS[1], KEYS[2]})\nupdate({KEYS[3], KEYS[4]})\nreturn 1";

        Script::run($this->metrics->connection(), $script, 4,
            'queue:'.$event->job->getQueue(), 'measured_queues',
            'job:'.$event->payload->displayName(), 'measured_jobs',
            str_replace(',', '.', (string) $elapsed)
        );

        $this->watch->forget($id);
    }
}
