<?php

namespace IdQueue\Compatibility;

use Illuminate\Queue\Jobs\InspectedJob;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Redis\Connections\PhpRedisClusterConnection;
use Illuminate\Redis\Connections\PredisClusterConnection;
use Illuminate\Support\Carbon;
use InvalidArgumentException;

final class Framework
{
    public static function isCluster(Connection $connection): bool
    {
        // Redis connections forward unknown methods to the server in Laravel 12.
        if (method_exists($connection, 'isCluster')) {
            return $connection->isCluster();
        }

        if ($connection instanceof PhpRedisClusterConnection || $connection instanceof PredisClusterConnection) {
            throw new InvalidArgumentException('Redis Cluster requires Laravel 13.48 or later.');
        }

        return false;
    }

    public static function inspected(string|array $json, string $queue): object
    {
        $payload = $json;
        if (is_string($payload)) {
            if (class_exists(InspectedJob::class)) {
                return InspectedJob::fromPayload($payload, queue: $queue);
            }

            $payload = json_decode($payload, true, flags: JSON_THROW_ON_ERROR);
        }

        // ID jobs already have an array. Keep the command opaque and
        // expose the same fields on Laravel 12, which lacks InspectedJob.
        $fields = [
            'uuid' => $payload['uuid'] ?? null,
            'queue' => $queue,
            'name' => $payload['displayName'] ?? null,
            'attempts' => (int) ($payload['attempts'] ?? 0),
            'payload' => $payload,
            'createdAt' => isset($payload['createdAt']) ? Carbon::createFromTimestamp($payload['createdAt']) : null,
        ];

        return class_exists(InspectedJob::class) ? new InspectedJob(...$fields) : (object) $fields;
    }
}
