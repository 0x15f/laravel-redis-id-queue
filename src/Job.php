<?php

namespace IdQueue;

use Illuminate\Bus\Batchable;
use Illuminate\Bus\BatchRepository;
use Illuminate\Container\Container;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Queue\Events\JobFailed;
use Illuminate\Queue\Jobs\RedisJob;
use Illuminate\Queue\ManuallyFailedException;
use Illuminate\Queue\TimeoutExceededException;
use Throwable;

final class Job extends RedisJob
{
    public bool $acknowledged = false;
    public ?float $horizonTimer = null;
    private ?EventJson $eventJson = null;

    public function __construct(
        Container $container,
        IdQueue $redis,
        array $data,
        string $connection,
        string $queue,
        public readonly string $member,
        public readonly string $token,
        // Keep getQueue() logical, but never follow a new route for an existing lease.
        public readonly ?string $reservationQueue = null,
    ) {
        // Reuse Laravel's job lifecycle. Materialize JSON only for callers that ask for it.
        $this->decoded = $data;
        parent::__construct($container, $redis, null, null, $connection, $queue);
    }

    /**
     * Laravel's Job::fail() dispatches JobFailed even if delete() did not
     * remove the reservation. Only the worker that won the Redis ACK can
     * run failure hooks, release unique locks or write a failed-job record.
     */
    public function fail($e = null)
    {
        $this->markAsFailed();

        if ($this->isDeleted()) {
            return;
        }

        if ($e instanceof TimeoutExceededException) {
            $this->rollBackTimedOutJob($e);
        }

        try {
            $this->delete();
            if ($this->acknowledged) {
                $this->failed($e);
            }
        } finally {
            if ($this->acknowledged) {
                $this->resolve(Dispatcher::class)->dispatch(new JobFailed(
                    $this->getConnectionName(), $this, $e ?? new ManuallyFailedException
                ));
            }
        }
    }

    /** Preserve framework timeout cleanup before the failed-job provider writes. */
    private function rollBackTimedOutJob(TimeoutExceededException $e): void
    {
        $command = $this->payload()['data']['commandName'] ?? null;
        if ($command && in_array(Batchable::class, class_uses_recursive($command), true)) {
            $batches = $this->resolve(BatchRepository::class);
            try {
                $batches->rollBack();
            } catch (Throwable) {
                // As in Laravel, continue logging even if no batch transaction exists.
            }
        }

        if ($this->shouldRollBackDatabaseTransaction($e)) {
            $database = $this->container['config']['queue.failed.database'];
            $this->container['db']->connection($database)->rollBack(0);
        }
    }

    public function forgetFailureReceipt(): void
    {
        if ($this->redis->getConfig()['dashboard_receipts'] ?? false) {
            $key = $this->reservationQueue !== null
                ? Store::key($this->reservationQueue)
                : $this->redis->getQueue($this->queue);
            (new DashboardReceipts($this->redis->getConnection(), $key))
                ->forget($this->member);
        }
    }

    public function payload()
    {
        return $this->decoded;
    }

    public function getRawBody()
    {
        return $this->job ??= json_encode($this->decoded, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
    }

    /** @internal Share one immutable snapshot across reservation, release and deletion. */
    public function eventJson(): ?EventJson
    {
        if ($this->reserved !== null) {
            return null;
        }

        return $this->eventJson ??= EventJson::capture(
            array_replace($this->decoded, ['attempts' => $this->attempts()]),
            JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR
        );
    }

    public function getReservedJob()
    {
        return $this->reserved ??= $this->eventJson?->value() ?? json_encode(
            array_replace($this->decoded, ['attempts' => $this->attempts()]),
            JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR
        );
    }
}
