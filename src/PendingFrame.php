<?php

declare(strict_types=1);

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Redis\Connections\Connection;
use Predis\Client;
use Redis;
use RedisException;
use RuntimeException;

/**
 * Read the pending Horizon frame in the same script that inserts the queue
 * entry. The new entry owns its bytes, even if Horizon expires immediately.
 *
 * @internal
 */
final class PendingFrame
{
    public static function key(Connection $connection, string $id): ?string
    {
        $prefix = self::prefix($connection);

        return $prefix === null ? null : $prefix.$id;
    }

    private static function prefix(Connection $connection): ?string
    {
        if (Framework::isCluster($connection)) {
            return null;
        }

        $client = $connection->client();
        if ($client::class === Redis::class) {
            return (string) $client->getOption(Redis::OPT_PREFIX);
        }

        return $client::class === Client::class && Script::standardKeys($connection)
            ? (string) $client->getOptions()->prefix : null;
    }

    /**
     * Both clients would otherwise prepend the queue prefix to the Horizon
     * key. Qualify every key explicitly without changing any client options.
     */
    public static function push(Connection $connection, string $script, array $keys, string|array $source, array $args): int
    {
        $result = self::execute($connection, $script, $keys, $source, $args);

        return is_int($result) ? $result : throw new RuntimeException('Unknown outcome of Redis queue insertion.');
    }

    /** A combined ACK can return a structured error after lease removal. */
    public static function execute(Connection $connection, string $script, array $keys, string|array $source, array $args): int|array
    {
        $prefix = self::prefix($connection);
        if ($prefix === null) {
            return -1;
        }

        foreach ($keys as $index => $key) {
            $keys[$index] = $prefix.$key;
        }
        if (is_array($source)) {
            array_push($keys, ...$source);
        } else {
            $keys[] = $source;
        }
        $client = $connection->client();
        $arguments = [count($keys), ...$keys, ...$args];

        foreach (['EVALSHA' => Script::digest($script), 'EVAL' => $script] as $command => $code) {
            if ($client instanceof Redis) {
                $client->clearLastError();
                try {
                    $result = $client->rawCommand($command, $code, ...$arguments);
                    $error = $client->getLastError();
                } catch (RedisException $e) {
                    if ($command === 'EVALSHA' && str_starts_with($e->getMessage(), 'NOSCRIPT ')) {
                        continue;
                    }
                    throw $e;
                }
            } else {
                $result = $client->executeRaw([$command, $code, ...$arguments], $failed);
                $error = $failed ? (string) $result : null;
            }

            if ($error && $command === 'EVALSHA' && str_starts_with($error, 'NOSCRIPT ')) {
                continue;
            }
            if ($error || (! is_int($result) && ! is_array($result))) {
                throw new RuntimeException($error ?: 'Unknown outcome of Redis queue write.');
            }

            return $result;
        }

        throw new RuntimeException('Unable to load queue insertion script.');
    }
}
