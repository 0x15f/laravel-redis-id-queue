<?php

namespace IdQueue;

use Laravel\Horizon\JobPayload;

/** Make the same binary frame available to synchronous listeners on enqueue. */
final class DashboardPayload extends JobPayload
{
    public function __construct(
        JobPayload $original,
        public readonly string $connectionName,
        public readonly string $queueName,
        private readonly ?string $frame = null,
        public readonly bool $rawDispatch = false,
    ) {
        $this->value = $original->value;
        $this->decoded = $original->decoded;
    }

    public function frame(): ?string
    {
        return $this->frame;
    }
}
