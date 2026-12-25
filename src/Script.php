<?php

namespace IdQueue;

use Illuminate\Redis\Connections\Connection;
use RuntimeException;

final class Script
{
    /**
     * Send only the script digest on warmed connections. A definite NOSCRIPT
     * means nothing ran. Never replay an ambiguous write after a network error.
     */
    public static function run(Connection $connection, string $script, int $keys, mixed ...$args): mixed
    {
        $client = $connection->client();

        if (! $client instanceof \Redis) {
            return $connection->eval($script, $keys, ...$args);
        }

        $client->clearLastError();
        try {
            $result = $client->evalSha(sha1($script), $args, $keys);
            $error = $client->getLastError();

            if (! $error) {
                return $result;
            }
            if (! str_starts_with($error, 'NOSCRIPT')) {
                throw new RuntimeException($error);
            }
        } catch (\RedisException $e) {
            if (! str_starts_with($e->getMessage(), 'NOSCRIPT')) {
                throw $e;
            }
        }

        $client->clearLastError();
        $result = $connection->eval($script, $keys, ...$args);
        if ($error = $client->getLastError()) {
            throw new RuntimeException($error);
        }

        return $result;
    }
}
