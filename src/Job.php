<?php

namespace IdQueue;

use Illuminate\Container\Container;
use Illuminate\Queue\Jobs\RedisJob;

final class Job extends RedisJob
{
    public bool $acknowledged = false;

    public function __construct(
        Container $container,
        IdQueue $redis,
        array $data,
        string $connection,
        string $queue,
        public readonly string $member,
        public readonly string $token,
    ) {
        // Reuse Laravel's job lifecycle. Materialize JSON only for callers that ask for it.
        $this->decoded = $data;
        parent::__construct($container, $redis, null, null, $connection, $queue);
    }

    public function payload()
    {
        return $this->decoded;
    }

    public function getRawBody()
    {
        return $this->job ??= json_encode($this->decoded, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
    }

    public function getReservedJob()
    {
        return $this->reserved ??= json_encode(
            array_replace($this->decoded, ['attempts' => $this->attempts()]),
            JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR
        );
    }
}
