<?php

declare(strict_types=1);

namespace IdQueue\Middleware;

use Illuminate\Cache\DatabaseStore;
use Illuminate\Cache\RedisStore;
use Illuminate\Container\Container;
use Illuminate\Contracts\Cache\Factory;
use Illuminate\Contracts\Queue\Job;
use InvalidArgumentException;
use LogicException;
use RuntimeException;

/**
 * Suppress concurrent and recently completed deliveries of one business operation.
 * Keep the operation key stable across retries, including manually dispatched retries.
 */
final class OncePerOperation
{
    public function __construct(
        private readonly string $key,
        private readonly int $lockSeconds = 120,
        private readonly int $rememberSeconds = 86400,
        private readonly int $releaseAfter = 10,
        private readonly string $store = 'redis',
    ) {
        if (trim($key) === '' || trim($store) === '' || min($lockSeconds, $rememberSeconds, $releaseAfter) < 1) {
            throw new InvalidArgumentException('The operation key, cache store and positive durations are required.');
        }
    }

    public function handle(object $command, callable $next): mixed
    {
        $job = $command->job ?? null;
        if (! $job instanceof Job) {
            throw new LogicException('OncePerOperation requires a queued command using InteractsWithQueue.');
        }

        $cache = Container::getInstance()->make(Factory::class)->store($this->store);
        $store = $cache->getStore();
        if (! $store instanceof RedisStore && ! $store instanceof DatabaseStore) {
            throw new LogicException('Use a shared Redis or database cache store for OncePerOperation.');
        }

        $key = 'idq:operation:'.hash('sha256', $this->key);
        $lock = $store->lock($key.':lock', $this->lockSeconds);
        if (! $lock->get()) {
            $job->release($this->releaseAfter);

            return null;
        }

        try {
            if ($cache->has($key.':done')) {
                return null;
            }

            $result = $next($command);
            if (! $job->hasFailed() && ! $job->isDeletedOrReleased()) {
                if (! $cache->put($key.':done', true, $this->rememberSeconds)) {
                    throw new RuntimeException('Could not record the completed queue operation.');
                }
            }

            return $result;
        } finally {
            $lock->release();
        }
    }
}
