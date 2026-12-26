<?php

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Queue\Connectors\ConnectorInterface;
use Illuminate\Queue\QueueManager;
use Illuminate\Redis\Connections\Connection;
use Illuminate\Support\ConfigurationUrlParser;
use Illuminate\Support\ServiceProvider as Provider;
use InvalidArgumentException;

final class ServiceProvider extends Provider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/id-queue.php', 'id-queue');
        if ($this->app->runningInConsole()) {
            $this->publishes([__DIR__.'/../config/id-queue.php' => config_path('id-queue.php')], 'id-queue-config');
        }
    }

    public static function validateTransport(Connection $transport, bool $dashboard = false): void
    {
        if ($dashboard && ! method_exists(Connection::class, 'hasHashTag')
            && config('database.redis.clusters.'.config('horizon.use', 'default')) !== null) {
            // Older Horizon integrations silently resolve a cluster to its first seed.
            throw new InvalidArgumentException('A clustered Horizon repository requires Laravel 13.48 or later.');
        }

        $client = $transport->client();
        if ($client instanceof \Predis\Client && ! $client->getOptions()->exceptions) {
            throw new InvalidArgumentException('Predis must throw exceptions on Redis errors.');
        }

        if (($client instanceof \Redis || $client instanceof \RedisCluster) && (
            $client->getOption(\Redis::OPT_SERIALIZER) !== \Redis::SERIALIZER_NONE
            || (defined('Redis::OPT_COMPRESSION') && $client->getOption(\Redis::OPT_COMPRESSION) !== \Redis::COMPRESSION_NONE)
        )) {
            throw new InvalidArgumentException('Use a Redis connection without client compression or serialization. Set the queue codec instead.');
        }

        if (! Framework::isCluster($transport)) {
            return;
        }

        self::validateClusterDatabase($transport->getName());

        if ($client instanceof \RedisCluster) {
            $prefix = (string) $client->getOption(\Redis::OPT_PREFIX);
        } elseif ($client instanceof \Predis\Client && $client->getConnection() instanceof \Predis\Connection\Cluster\RedisCluster) {
            // Retrying a disconnected write could enqueue a second copy.
            $client->getConnection()->setRetryLimit(0);
            $prefix = (string) $client->getOptions()->prefix?->getPrefix();
        } else {
            throw new InvalidArgumentException('Use native Redis Cluster with PhpRedis or Predis and the redis cluster strategy.');
        }

        // Queue keys supply their own tag. Horizon scripts instead rely on a
        // common prefix because their keys include unrelated job IDs and indexes.
        if (($dashboard || str_contains($prefix, '{')) && ! Connection::hasHashTag($prefix)) {
            throw new InvalidArgumentException($dashboard
                ? 'The Horizon Redis Cluster prefix needs a non-empty hash tag, e.g. {horizon}:'
                : 'Use a queue prefix without braces or with a valid Redis Cluster hash tag.');
        }
    }

    private static function validateClusterDatabase(?string $name): void
    {
        // PhpRedis silently drops database numbers from cluster seeds.
        $config = config('database.redis', []);
        $cluster = $config['clusters'][$name] ?? [];
        $parser = new ConfigurationUrlParser;
        $options = array_merge(
            $config['options'] ?? [],
            $config['clusters']['options'] ?? [],
            $parser->parseConfiguration($cluster['options'] ?? []),
        );
        unset($cluster['options']);

        foreach (array_merge($cluster, [$options]) as $entry) {
            $entry = $parser->parseConfiguration($entry);
            foreach ([$entry['database'] ?? 0, $entry['parameters']['database'] ?? 0] as $database) {
                if ((string) $database !== '0') {
                    throw new InvalidArgumentException('Redis Cluster only supports database 0.');
                }
            }
        }
    }

    public function boot(QueueManager $queues): void
    {
        Rollout::apply($this->app['config'], $queues,
            $this->app->getProvider(\Laravel\Horizon\HorizonServiceProvider::class) !== null);

        if (! in_array(config('id-queue.dashboard'), [false, true, 'read'], true)) {
            throw new InvalidArgumentException('ID_QUEUE_DASHBOARD must be false, read or true.');
        }
        if (! is_bool(config('id-queue.inline_metrics', false))) {
            throw new InvalidArgumentException('ID_QUEUE_INLINE_METRICS must be true or false.');
        }
        if (! is_bool(config('id-queue.inline_push', false))) {
            throw new InvalidArgumentException('ID_QUEUE_INLINE_PUSH must be true or false.');
        }

        if (! is_bool(config('id-queue.inline_ack', false))) {
            throw new InvalidArgumentException('ID_QUEUE_INLINE_ACK must be true or false.');
        }

        $completion = null;
        $inlineTags = false;
        if (class_exists(\Laravel\Horizon\Repositories\RedisJobRepository::class)) {
            $this->app->bind(\Laravel\Horizon\Listeners\MarshalFailedEvent::class, HorizonFailure::class);
        }
        if (config('id-queue.dashboard') && class_exists(\Laravel\Horizon\Repositories\RedisJobRepository::class)) {
            if (config('id-queue.dashboard') === true) {
                $pushed = \Laravel\Horizon\Listeners\StoreMonitoredTags::class;
                if (config('id-queue.inline_push') && ! $this->app->bound($pushed) && class_exists($pushed)) {
                    $file = (new \ReflectionClass($pushed))->getFileName();
                    if ($file && is_readable($file)
                        && hash_file('sha256', $file) === 'db6c369aad894b1a1b28acb6e7e22a98e650e4ab863f89570ecffbf2137ed3b8') {
                        $this->app->bind($pushed, InlinePushTags::class);
                        $inlineTags = true;
                    }
                }

                $metrics = \Laravel\Horizon\Listeners\UpdateJobMetrics::class;
                $useMetrics = ! $this->app->bound($metrics)
                    && ! method_exists(\Laravel\Horizon\Repositories\RedisMetricsRepository::class, 'incrementQueueAndJob');
                if ($useMetrics) {
                    $this->app->bind($metrics, HorizonMetrics::class);
                }

                // Only replace the listener whose completion contract we know.
                $listener = \Laravel\Horizon\Listeners\MarkJobAsComplete::class;
                if (! $this->app->bound($listener) && class_exists($listener)) {
                    $file = (new \ReflectionClass($listener))->getFileName();
                    if ($file && is_readable($file)
                        && hash_file('sha256', $file) === 'ea19483f7e4bd01a25d47d616bd09b0abac3fe85ca2902f54d20694c4d28d5d0') {
                        if ($useMetrics && config('id-queue.inline_metrics') === true) {
                            // A later provider may replace the listener with a custom factory.
                            // Do not resolve it early or consume its event in that case.
                            $binding = $this->app->getBindings()[$metrics]['concrete'];
                            $this->app->bind($listener, static function ($app) use ($metrics, $binding) {
                                $owned = ($app->getBindings()[$metrics]['concrete'] ?? null) === $binding
                                    && ! $app->isShared($metrics);

                                return $app->make($owned ? InlineHorizonCompletion::class : HorizonCompletion::class);
                            });
                        } else {
                            $this->app->bind($listener, HorizonCompletion::class);
                        }
                        if (config('id-queue.inline_ack') === true) {
                            $completion = [$this->app->getBindings()[$listener]['concrete'], $binding ?? null];
                        }
                    }
                }
                $this->app->extend(\Laravel\Horizon\Contracts\TagRepository::class, function ($tags) {
                    return $tags::class === \Laravel\Horizon\Repositories\RedisTagRepository::class
                        ? new HorizonTags($tags->redis)
                        : $tags;
                });
            }

            $this->app->singleton(\Laravel\Horizon\Contracts\JobRepository::class, function ($app) {
                self::validateTransport($app['redis']->connection('horizon'), true);

                return new DashboardRepository($app['redis']);
            });
        }

        if ($this->app->runningInConsole()) {
            $this->commands([Console\CheckQueue::class]);
        }
        // Horizon normally purges history before invoking the driver's clear().
        foreach (config('queue.connections', []) as $options) {
            if (in_array($options['driver'] ?? null, ['redis-id', 'horizon-id'], true)
                && ($options['migration'] ?? 'off') !== 'off'
                && class_exists(\Laravel\Horizon\Console\ClearCommand::class)) {
                $this->app->bind(\Laravel\Horizon\Console\ClearCommand::class, Console\ClearHorizonQueue::class);
                break;
            }
        }

        foreach (['redis-id', 'horizon-id'] as $driver) {
            $queues->addConnector($driver, fn () => new class($inlineTags, $completion) implements ConnectorInterface {
                public function __construct(private bool $inlineTags, private ?array $completion) {}

                public function connect(array $config)
                {
                    if ($config['driver'] === 'horizon-id' && ! class_exists(\Laravel\Horizon\JobPayload::class)) {
                        throw new InvalidArgumentException('The horizon-id connector requires laravel/horizon.');
                    }

                    if (! empty($config['dashboard_receipts']) &&
                        ($config['driver'] !== 'horizon-id' || config('id-queue.dashboard') !== true)) {
                        throw new InvalidArgumentException('Dashboard receipts require horizon-id and ID_QUEUE_DASHBOARD=true.');
                    }

                    if (array_key_exists('retry_after', $config) && $config['retry_after'] === null) {
                        throw new InvalidArgumentException('ID queues need a finite retry_after greater than your longest worker timeout.');
                    }
                    foreach (['retry_after', 'block_for', 'migration_batch_size'] as $option) {
                        if (isset($config[$option]) && ! filter_var($config[$option], FILTER_VALIDATE_INT, [
                            'options' => ['min_range' => 1],
                        ])) {
                            throw new InvalidArgumentException("$option must be a positive integer when set.");
                        }
                    }

                    foreach (['mirror_bodies', 'sparse_attempts', 'dashboard_receipts', 'compress_encrypted',
                        'pack_encrypted', 'compact_metadata', 'compact_defaults', 'lazy_events', 'lazy_dispatch',
                        'migration_window', 'lazy_migrations', 'idle_probe'] as $flag) {
                        if (isset($config[$flag]) && ! is_bool($config[$flag])) {
                            throw new InvalidArgumentException("$flag must be a boolean.");
                        }
                    }
                    Codec::assertAvailable($config['required_codecs'] ?? []);

                    $transport = app('redis')->connection($config['connection'] ?? 'default');
                    ServiceProvider::validateTransport($transport);

                    $queue = new IdQueue(
                        app('redis'), $config['queue'] ?? 'default', $config['connection'] ?? 'default',
                        $config['retry_after'] ?? 90, $config['block_for'] ?? null,
                        $config['after_commit'] ?? false, $config['migration_batch_size'] ?? 100,
                    );
                    if (config('id-queue.inline_push', false) === true
                        && $config['driver'] === 'horizon-id' && config('id-queue.dashboard') === true
                        && ! Framework::isCluster($transport)) {
                        $queue->enableInlinePush($this->inlineTags);
                    }
                    if ($this->completion !== null && $config['driver'] === 'horizon-id'
                        && empty($config['dashboard_receipts']) && ! Framework::isCluster($transport)) {
                        $queue->enableInlineAck($this->completion);
                    }
                    $queue->setConfig($config);

                    return $queue;
                }
            });
        }
    }
}
