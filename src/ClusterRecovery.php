<?php

declare(strict_types=1);

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Container\Container;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Redis\RedisManager;
use Predis\Connection\ConnectionException;
use Predis\Connection\Resource\Exception\StreamInitException;
use Predis\Response\ServerException;
use Predis\TimeoutException;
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
        } catch (RedisClusterException|ServerException|ConnectionException|StreamInitException|TimeoutException $error) {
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
                // A refused seed can throw StreamInitException without a node
                // reference. Let Predis remove failed seeds for CLUSTER SLOTS
                // only. Cap its exponential backoff even for large clusters.
                $pool = $fresh->client()->getConnection();
                $pool->setRetryLimit(max(0, min(5, count($pool) - 1)));
                try {
                    $pool->askSlotMap();
                } catch (ConnectionException|StreamInitException|TimeoutException $unreachable) {
                    $manager->purge($name);
                    throw $error;
                } finally {
                    $pool->setRetryLimit(0);
                }
            }
            if (! $readOnly) {
                throw $error;
            }

            return $operation();
        }
    }
}
