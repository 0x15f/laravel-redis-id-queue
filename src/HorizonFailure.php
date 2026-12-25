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

        if (! $event->job instanceof Job) {
            parent::handle($event);
            return;
        }

        $job = $event->job;
        $name = $job->reservationQueue ?? $job->getQueue();
        $failed = new \Laravel\Horizon\Events\JobFailed($event->exception, $job, $job->getReservedJob());
        $failed->payload = new DashboardPayload($failed->payload, $event->connectionName, $name);
        $this->events->dispatch($failed->connection($event->connectionName)->queue($name));
        $job->forgetFailureReceipt();
    }
}
