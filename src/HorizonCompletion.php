<?php

namespace IdQueue;

use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\MarkJobAsComplete;

/** Combine the two Horizon indexes only for the package's own successful jobs. */
class HorizonCompletion extends MarkJobAsComplete
{
    public function handle(JobDeleted $event)
    {
        if (InlineAck::consume($event)) {
            return;
        }
        $payload = $event->payload;
        if ($payload instanceof DashboardPayload && $event->job instanceof Job
            && $this->jobs instanceof DashboardRepository && $this->tags instanceof HorizonTags
            && $this->jobs->redis === $this->tags->redis
            && $event->connectionName === $payload->connectionName && $event->queue === $payload->queueName
            && ! $event->job->hasFailed() && ! $payload->isRetry()
            && $this->complete($event)) {
            return;
        }

        return parent::handle($event);
    }

    protected function complete(JobDeleted $event): bool
    {
        return $this->jobs->completeWithTags($event->payload, $this->tags);
    }
}
