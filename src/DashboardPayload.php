<?php

namespace IdQueue;

use Laravel\Horizon\JobPayload;

/** Make the same binary frame available to synchronous listeners on enqueue. */
final class DashboardPayload extends JobPayload
{
    /** Set only after the pending record was written by the compact repository. */
    private ?string $pendingKey = null;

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

    /** @internal */
    public function storedOn(\Illuminate\Redis\Connections\Connection $redis): void
    {
        $this->pendingKey = PendingFrame::key($redis, $this->id());
    }

    /** @internal */
    public function pendingKey(): ?string
    {
        return $this->pendingKey;
    }

    public function frame(): ?string
    {
        return $this->frame;
    }
}
