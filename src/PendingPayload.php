<?php

namespace IdQueue;

use Laravel\Horizon\JobPayload;

/**
 * Horizon normally materializes the prepared JSON in set(). Keep just its
 * metadata during compression so the codec can free its temporary buffers
 * before we allocate the event JSON. Listeners receive a normal JobPayload.
 *
 * @internal
 */
final class PendingPayload extends JobPayload
{
    public function set(array $values)
    {
        $this->decoded = array_merge($this->decoded, $values);

        return $this;
    }

    public function materialize(): JobPayload
    {
        $payload = new JobPayload('{}');
        $payload->decoded = $this->decoded;
        $payload->value = json_encode($this->decoded);

        return $payload;
    }
}
