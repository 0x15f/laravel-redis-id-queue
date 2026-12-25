<?php

namespace IdQueue;

use Illuminate\Queue\Connectors\ConnectorInterface;
use Illuminate\Queue\QueueManager;
use Illuminate\Support\ServiceProvider as Provider;
use InvalidArgumentException;

final class ServiceProvider extends Provider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/id-queue.php', 'id-queue');
    }

    public static function validateTransport($transport): void
    {
        if ($transport->isCluster()) {
            throw new InvalidArgumentException('ID queues currently support standalone Redis only.');
        }

        $client = $transport->client();
        if ($client instanceof \Redis && (
            $client->getOption(\Redis::OPT_SERIALIZER) !== \Redis::SERIALIZER_NONE
            || (defined('Redis::OPT_COMPRESSION') && $client->getOption(\Redis::OPT_COMPRESSION) !== \Redis::COMPRESSION_NONE)
        )) {
            throw new InvalidArgumentException('Use a Redis connection without client compression or serialization. Set the queue codec instead.');
        }
    }

    public function boot(QueueManager $queues): void
    {
        if (! in_array(config('id-queue.dashboard'), [false, true, 'read'], true)) {
            throw new InvalidArgumentException('ID_QUEUE_DASHBOARD must be false, read or true.');
        }

        if (config('id-queue.dashboard') && class_exists(\Laravel\Horizon\Repositories\RedisJobRepository::class)) {
            $this->app->bind(\Laravel\Horizon\Listeners\MarshalFailedEvent::class, HorizonFailure::class);
            if (config('id-queue.dashboard') === true) {
                $this->app->bind(\Laravel\Horizon\Listeners\UpdateJobMetrics::class, HorizonMetrics::class);
                $this->app->extend(\Laravel\Horizon\Contracts\TagRepository::class, function ($tags) {
                    return $tags::class === \Laravel\Horizon\Repositories\RedisTagRepository::class
                        ? new HorizonTags($tags->redis)
                        : $tags;
                });
            }

            $this->app->singleton(\Laravel\Horizon\Contracts\JobRepository::class, function ($app) {
                self::validateTransport($app['redis']->connection('horizon'));

                return new DashboardRepository($app['redis']);
            });
        }

        foreach (['redis-id', 'horizon-id'] as $driver) {
            $queues->addConnector($driver, fn () => new class implements ConnectorInterface {
                public function connect(array $config)
                {
                    if ($config['driver'] === 'horizon-id' && ! class_exists(\Laravel\Horizon\JobPayload::class)) {
                        throw new InvalidArgumentException('The horizon-id connector requires laravel/horizon.');
                    }

                    $transport = app('redis')->connection($config['connection'] ?? 'default');
                    ServiceProvider::validateTransport($transport);

                    $queue = new IdQueue(
                        app('redis'), $config['queue'] ?? 'default', $config['connection'] ?? 'default',
                        $config['retry_after'] ?? 90, $config['block_for'] ?? null,
                        $config['after_commit'] ?? false, $config['migration_batch_size'] ?? 100,
                    );
                    $queue->setConfig($config);

                    return $queue;
                }
            });
        }
    }
}
