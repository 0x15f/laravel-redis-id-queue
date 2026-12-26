<?php

namespace IdQueue;

use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\MarkJobAsComplete;

/** Combine the two Horizon indexes only for the package's own successful jobs. */
final class HorizonCompletion extends MarkJobAsComplete
{
    public function handle(JobDeleted $event)
    {
        $payload = $event->payload;
        if ($payload instanceof DashboardPayload && $event->job instanceof Job
            && $this->jobs instanceof DashboardRepository && $this->tags instanceof HorizonTags
            && $this->jobs->redis === $this->tags->redis
            && $event->connectionName === $payload->connectionName && $event->queue === $payload->queueName
            && ! $event->job->hasFailed() && ! $payload->isRetry()
            && $this->jobs->completeWithTags($payload, $this->tags)) {
            return;
        }

        return parent::handle($event);
    }
}
