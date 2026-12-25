<?php

namespace IdQueue\Compatibility;

use Laravel\Horizon\RedisQueue;
use Laravel\Horizon\Stopwatch;

/** Keep the stock JSON format while old producers and workers are still in service. */
final class LegacyHorizonQueue extends RedisQueue
{
    private ?\WeakMap $reservationTimers = null;

    public function pop($queue = null, $index = 0)
    {
        $job = parent::pop($queue, $index);
        if ($job !== null) {
            $watch = $this->container->make(Stopwatch::class);
            $this->reservationTimers ??= new \WeakMap;
            $this->reservationTimers[$job] = $watch->timers[$job->getJobId()] ?? null;
        }

        return $job;
    }

    public function pushRaw($payload, $queue = null, array $options = [])
    {
        try {
            return parent::pushRaw($payload, $queue, $options);
        } finally {
            // Horizon 5.52 keeps the last job alive and may reuse its tags
            // on the next raw retry. Newer implementations can clear it first.
            if (isset($this->lastPushed)) {
                $this->lastPushed = null;
            }
        }
    }

    public function deleteAndRelease($queue, $job, $delay)
    {
        $watch = $this->container->make(Stopwatch::class);
        $id = $job->getJobId();
        $started = $this->reservationTimers[$job] ?? null;
        $current = $watch->timers[$id] ?? null;
        try {
            parent::deleteAndRelease($queue, $job, $delay);
        } finally {
            if ($started !== null && ($watch->timers[$id] ?? null) === $started) {
                $watch->forget($id);
            } elseif ($current !== null && $current !== $started && ! isset($watch->timers[$id])) {
                // A release listener may have cleared a newer reservation with the same ID.
                $watch->timers[$id] = $current;
            }
        }
    }
}
