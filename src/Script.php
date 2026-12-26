<?php

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Redis\Connections\Connection;
use Predis\Client;
use Predis\Command\Processor\KeyPrefixProcessor;
use Predis\Command\RedisFactory;
use Predis\Response\ErrorInterface;
use Predis\Response\ServerException;
use RuntimeException;

final class Script
{
    /**
     * Send only the script digest on warmed connections. A definite NOSCRIPT
     * means nothing ran. Never replay an ambiguous write after a network error.
     */
    public static function run(Connection $connection, string $script, int $keys, mixed ...$args): mixed
    {
        return self::runArgs($connection, $script, $keys, $args);
    }

    /** @internal Avoid unpacking a list just to collect it again. */
    public static function runArgs(Connection $connection, string $script, int $keys, array $args): mixed
    {
        if (Framework::isCluster($connection)) {
            return ClusterRecovery::run($connection, fn () => self::execute($connection, $script, $keys, $args));
        }

        return self::execute($connection, $script, $keys, $args);
    }

    /** Custom command processors may rewrite the entire key instead of prepending a prefix. */
    public static function standardKeys(Connection $connection): bool
    {
        $client = $connection->client();
        if ($client::class === \Redis::class || $client::class === \RedisCluster::class) {
            return true;
        }
        if ($client::class !== Client::class) {
            return false;
        }

        $factory = $client->getCommandFactory();
        $prefix = $client->getOptions()->prefix;

        return $factory::class === RedisFactory::class && method_exists($factory, 'getProcessor')
            && $factory->getProcessor() === $prefix
            && ($prefix === null || (is_object($prefix) && $prefix::class === KeyPrefixProcessor::class))
            && $factory->getCommandClass('EVAL') === \Predis\Command\Redis\EVAL_::class
            && $factory->getCommandClass('EVALSHA') === \Predis\Command\Redis\EVALSHA::class;
    }

    /** @internal */
    public static function digest(string $script): string
    {
        // Only cache small, fixed scripts. Bound retention in long-lived workers.
        static $digests = [];
        if (! isset($digests[$script])) {
            $digest = sha1($script);
            if (count($digests) < 32 && strlen($script) <= 8192) {
                $digests[$script] = $digest;
            }
        } else {
            $digest = $digests[$script];
        }

        return $digest;
    }

    private static function execute(Connection $connection, string $script, int $keys, array $args): mixed
    {
        $client = $connection->client();

        $digest = self::digest($script);

        if (! $client instanceof \Redis && ! $client instanceof \RedisCluster) {
            // Skip Laravel's command_retries. Predis can report a cold script
            // cache either as an exception or as an error response.
            try {
                $result = $client->evalsha($digest, $keys, ...$args);
                if (! $result instanceof ErrorInterface) {
                    return $result;
                }
                if (! str_starts_with($result->getMessage(), 'NOSCRIPT ')) {
                    throw new RuntimeException($result->getMessage());
                }
            } catch (ServerException $e) {
                if (! str_starts_with($e->getMessage(), 'NOSCRIPT ')) {
                    throw $e;
                }
            }

            $result = $client->eval($script, $keys, ...$args);
            if ($result instanceof ErrorInterface) {
                throw new RuntimeException($result->getMessage());
            }

            return $result;
        }

        $client->clearLastError();
        try {
            $result = $client->evalSha($digest, $args, $keys);
            $error = $client->getLastError();

            if (! $error) {
                return $result;
            }
            if (! str_starts_with($error, 'NOSCRIPT ')) {
                throw new RuntimeException($error);
            }
        } catch (\RedisException|\RedisClusterException $e) {
            if (! str_starts_with($e->getMessage(), 'NOSCRIPT ')) {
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
