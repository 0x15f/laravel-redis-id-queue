<?php

declare(strict_types=1);

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Container\Container;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Redis\RedisManager;
use Predis\Connection\ConnectionException;
use Predis\Response\ServerException;
use RedisClusterException;

final class ClusterRecovery
{
    /**
     * A stale slot map may survive indefinitely in a long-lived worker. Evict
     * only the failing connection. A write with an uncertain outcome must
     * propagate to the caller. Only a read that re-resolves its connection
     * inside the callback is safe to repeat here.
     */
    public static function run(Connection $connection, callable $operation, bool $readOnly = false): mixed
    {
        try {
            return $operation();
        } catch (RedisClusterException|ServerException|ConnectionException $error) {
            if (! Framework::isCluster($connection) || ($error instanceof ServerException
                && ! preg_match('/^(MOVED|ASK|TRYAGAIN|CLUSTERDOWN|READONLY)\b/', $error->getMessage()))) {
                throw $error;
            }

            $container = Container::getInstance();
            $name = $connection->getName();
            if (! $name || ! $container->resolved('redis')) {
                throw $error;
            }

            $manager = $container->make('redis');
            if (! $manager instanceof RedisManager || ($manager->connections()[$name] ?? null) !== $connection) {
                throw $error;
            }

            $manager->purge($name);
            if ($connection->client() instanceof \Predis\Client) {
                // The manager rebuilds native Predis clients lazily, with default
                // retry limits. Restore the dedicated queue transport policy.
                $fresh = $manager->connection($name);
                ServiceProvider::validateTransport($fresh, $name === 'horizon');
                // Refresh slots before another command can use this pool. Only
                // CLUSTER SLOTS is retried. The new pool initially contains
                // just configured seeds. Drop each failed seed for this probe.
                $pool = $fresh->client()->getConnection();
                $remaining = count($pool);
                while ($remaining-- > 0) {
                    try {
                        $pool->askSlotMap();
                        break;
                    } catch (ConnectionException $unreachable) {
                        $pool->remove($unreachable->getConnection());
                        if ($remaining === 0 || count($pool) === 0) {
                            $manager->purge($name);
                            throw $error;
                        }
                    }
                }
            }
            if (! $readOnly) {
                throw $error;
            }

            return $operation();
        }
    }
}
