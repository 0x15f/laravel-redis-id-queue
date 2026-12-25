<?php

namespace IdQueue;

use IdQueue\Compatibility\Framework;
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
        if (Framework::isCluster($connection)) {
            return ClusterRecovery::run($connection, fn () => self::execute($connection, $script, $keys, ...$args));
        }

        return self::execute($connection, $script, $keys, ...$args);
    }

    private static function execute(Connection $connection, string $script, int $keys, mixed ...$args): mixed
    {
        $client = $connection->client();

        if (! $client instanceof \Redis && ! $client instanceof \RedisCluster) {
            // Skip Laravel's command_retries for writes with unknown outcomes.
            // Predis can return an error object instead of throwing.
            $result = $client->eval($script, $keys, ...$args);
            if ($result instanceof \Predis\Response\ErrorInterface) {
                throw new RuntimeException($result->getMessage());
            }

            return $result;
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
        } catch (\RedisException|\RedisClusterException $e) {
            if (! str_starts_with($e->getMessage(), 'NOSCRIPT')) {
                throw $e;
            }
        }

        $client->clearLastError();
        $result = $client->eval($script, $args, $keys);
        if ($error = $client->getLastError()) {
            throw new RuntimeException($error);
        }

        return $result;
    }
}
