<?php

declare(strict_types=1);

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Redis\Connections\Connection;
use Predis\Client;
use Predis\Command\Processor\KeyPrefixProcessor;
use Predis\Command\RedisFactory;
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
        if ($client::class === Client::class) {
            // executeRaw bypasses processors. Custom command mappings and
            // tenant prefixers must continue through the normal client path.
            $factory = $client->getCommandFactory();
            $prefix = $client->getOptions()->prefix;
            if ($factory::class === RedisFactory::class && method_exists($factory, 'getProcessor')
                && $factory->getProcessor() === $prefix
                && ($prefix === null || (is_object($prefix) && $prefix::class === KeyPrefixProcessor::class))
                && $factory->getCommandClass('EVAL') === \Predis\Command\Redis\EVAL_::class
                && $factory->getCommandClass('EVALSHA') === \Predis\Command\Redis\EVALSHA::class) {
                return (string) $prefix;
            }
        }

        return null;
    }

    /**
     * Both clients would otherwise prepend the queue prefix to the Horizon
     * key. Qualify every key explicitly without changing any client options.
     */
    public static function push(Connection $connection, string $script, array $keys, string $source, array $args): int
    {
        $prefix = self::prefix($connection);
        if ($prefix === null) {
            return -1;
        }

        foreach ($keys as $index => $key) {
            $keys[$index] = $prefix.$key;
        }
        $keys[] = $source;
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
            if ($error || ! is_int($result)) {
                throw new RuntimeException($error ?: 'Unknown outcome of Redis queue insertion.');
            }

            return $result;
        }

        throw new RuntimeException('Unable to load queue insertion script.');
    }
}
