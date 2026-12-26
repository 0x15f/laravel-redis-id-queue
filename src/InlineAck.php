<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Container\Container;
use Illuminate\Events\Dispatcher;
use Illuminate\Redis\Connections\Connection;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Contracts\MetricsRepository;
use Laravel\Horizon\Contracts\TagRepository;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Listeners\MarkJobAsComplete;
use Laravel\Horizon\Listeners\UpdateJobMetrics;
use Laravel\Horizon\Stopwatch;
use Predis\Response\ServerException;
use ReflectionMethod;
use RuntimeException;
use WeakMap;

/** @internal One synchronous lease removal, followed by one completion event. */
final class InlineAck
{
    private Connection $dashboard;
    private string $finish;
    private array $keys;
    private array $args;
    private bool $completed = false;
    private ?string $error = null;

    /** @var WeakMap<JobDeleted, self>|null */
    private static ?WeakMap $recorded = null;

    private function __construct(
        private Connection $queue,
        private ?HorizonMetrics $metrics,
    ) {}

    /** Planning can set a disposable marker, but cannot modify any job. */
    public static function prepare(Container $app, array $bindings, Connection $queue, JobDeleted $event): ?self
    {
        $events = $app['events'];
        $mark = MarkJobAsComplete::class;
        if ($events::class !== Dispatcher::class || ! method_exists($events, 'getRawListeners')
            || ! method_exists($events, 'shouldDeferEvent') || $event->payload->isRetry()
            || ($app->getBindings()[$mark]['concrete'] ?? null) !== $bindings[0] || $app->isShared($mark)) {
            return null;
        }

        $listeners = $events->getRawListeners()[JobDeleted::class] ?? [];
        if (($listeners[0] ?? null) !== $mark) {
            return null;
        }
        static $deferred, $extenders;
        $deferred ??= new ReflectionMethod(Dispatcher::class, 'shouldDeferEvent');
        $extenders ??= new ReflectionMethod(Container::class, 'getExtenders');
        $type = $bindings[1] === null ? HorizonCompletion::class : InlineHorizonCompletion::class;
        if ($deferred->invoke($events, JobDeleted::class) || $extenders->invoke($app, $mark)
            || $app->bound($type) || isset($app->contextual[$type]) || $extenders->invoke($app, $type)
            || ! $app->isShared(JobRepository::class) || ! $app->isShared(TagRepository::class)) {
            return null;
        }

        // Resolve shared dependencies, leaving listener construction and all
        // event delivery until Redis confirms ownership of the reservation.
        $jobs = $app->make(JobRepository::class);
        $tags = $app->make(TagRepository::class);
        if (! $jobs instanceof DashboardRepository || ! $tags instanceof HorizonTags || $jobs->redis !== $tags->redis) {
            return null;
        }

        $metrics = null;
        if ($bindings[1] !== null) {
            if (($listeners[1] ?? null) !== UpdateJobMetrics::class
                || ($app->getBindings()[UpdateJobMetrics::class]['concrete'] ?? null) !== $bindings[1]
                || $app->isShared(UpdateJobMetrics::class) || $extenders->invoke($app, UpdateJobMetrics::class)
                || $app->bound(HorizonMetrics::class) || isset($app->contextual[HorizonMetrics::class])
                || $extenders->invoke($app, HorizonMetrics::class)
                || ! $app->isShared(Stopwatch::class) || ! $app->isShared(MetricsRepository::class)) {
                return null;
            }
            $metrics = new HorizonMetrics($app->make(MetricsRepository::class), $app->make(Stopwatch::class));
            if (! $metrics->canCombine($jobs)) {
                return null;
            }
        }

        $plan = new self($queue, $metrics);

        return $jobs->completeWithTags($event->payload, $tags, $metrics?->sample($event), $plan)
            ? $plan : null;
    }

    public function stage(Connection $dashboard, string $script, array $keys, array $args): bool
    {
        $shared = InlineConnection::shared($this->queue, $dashboard);
        if ($shared === null) {
            return false;
        }

        [$prefix, $proof] = $shared;
        $this->dashboard = $dashboard;
        $this->finish = $script;
        $this->keys = [$proof];
        foreach ($keys as $key) {
            $this->keys[] = $prefix.$key;
        }
        $this->args = $args;

        return true;
    }

    /** Null permits the ordinary ACK only when no queue mutation could have occurred. */
    public function run(Connection $redis, string $ack, array $keys, array $args): ?bool
    {
        if ($redis !== $this->queue) {
            return null;
        }

        static $scripts = [];
        $script = $scripts[(int) ($this->metrics !== null)] ??= "local function ack(KEYS, ARGV)\n".$ack."\nend\n"
            ."local function complete(KEYS, ARGV)\n".$this->finish."\nend\n".<<<'LUA'
if redis.pcall('exists', KEYS[6]) ~= 1 then return -1 end
if ack({unpack(KEYS, 1, 5)}, {ARGV[1], ARGV[2]}) ~= 1 then return 0 end
-- The queue is already acknowledged. Report failures without retrying
-- a partially applied completion, tag index update or metrics sample.
local ok, result = pcall(complete, {unpack(KEYS, 7)}, {unpack(ARGV, 3)})
if not ok then return {'acked', tostring(result)} end
if type(result) == 'table' and result.err then return {'acked', result.err} end
-- On an expired record or an inconclusive tag check, the listener needs
-- the original payload. Neither case has written dashboard state.
if result == 0 or result == -1 then return 1 end
if result == 1 then return 2 end
return {'acked', 'Unexpected Horizon completion reply'}
LUA;
        try {
            $result = PendingFrame::execute($redis, $script, $keys, $this->keys, [...$args, ...$this->args]);
        } catch (RuntimeException|ServerException $error) {
            $message = $error->getMessage();
            if (str_starts_with($message, 'NOPERM ') && str_contains($message, 'permissions to access')
                && ! str_contains($message, 'user_script')) {
                return null;
            }
            throw $error;
        }

        if ($result === -1) {
            InlineConnection::forget($this->dashboard);

            return null;
        }
        if (is_array($result) && ($result[0] ?? null) === 'acked' && is_string($result[1] ?? null)) {
            $this->error = $result[1];

            return true;
        }
        if (! in_array($result, [0, 1, 2], true)) {
            throw new RuntimeException('Unknown outcome of Redis queue acknowledgement.');
        }
        $this->completed = $result === 2;

        return $result !== 0;
    }

    public function dispatch(JobDeleted $event, Dispatcher $events): void
    {
        if ($this->error !== null) {
            throw new RuntimeException('Queue acknowledged but Horizon update failed: '.$this->error);
        }
        if (! $this->completed) {
            $events->dispatch($event);

            return;
        }

        self::$recorded ??= new WeakMap;
        self::$recorded[$event] = $this;
        try {
            $events->dispatch($event);
        } finally {
            unset(self::$recorded[$event]);
        }
    }

    public static function consume(JobDeleted $event): bool
    {
        $plan = self::$recorded[$event] ?? null;
        if ($plan === null) {
            return false;
        }
        unset(self::$recorded[$event]);
        $plan->metrics?->recorded($event);

        return true;
    }
}
