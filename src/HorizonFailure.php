<?php

namespace IdQueue;

use Illuminate\Queue\Events\JobFailed;
use Laravel\Horizon\Listeners\MarshalFailedEvent;

/** A worker whose lease expired cannot mark its replacement's job as failed. */
final class HorizonFailure extends MarshalFailedEvent
{
    public function handle(JobFailed $event)
    {
        if ($event->job instanceof Job && ! $event->job->acknowledged) {
            return;
        }

        parent::handle($event);
    }
}
