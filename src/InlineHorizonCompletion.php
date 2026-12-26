<?php

namespace IdQueue;

use Illuminate\Events\Dispatcher;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\MarkJobAsComplete;
use Laravel\Horizon\Listeners\UpdateJobMetrics;

/** @internal Only combine adjacent, unmodified Horizon listeners. */
final class InlineHorizonCompletion extends HorizonCompletion
{
    protected function complete(JobDeleted $event): bool
    {
        $events = app('events');
        $listeners = $events::class === Dispatcher::class && method_exists($events, 'getRawListeners')
            ? ($events->getRawListeners()[JobDeleted::class] ?? []) : [];
        if (($listeners[0] ?? null) !== MarkJobAsComplete::class
            || ($listeners[1] ?? null) !== UpdateJobMetrics::class) {
            return parent::complete($event);
        }

        $metrics = app(UpdateJobMetrics::class);
        if (! $metrics instanceof HorizonMetrics || ! $metrics->canCombine($this->jobs)) {
            return parent::complete($event);
        }

        $sample = $metrics->sample($event);
        if (! $this->jobs->completeWithTags($event->payload, $this->tags, $sample)) {
            return false;
        }

        $metrics->recorded($event);

        return true;
    }
}
