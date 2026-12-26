<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Container\Container;
use Illuminate\Events\Dispatcher;
use Illuminate\Redis\Connections\Connection;
use Laravel\Horizon\Events\JobPending;
use Laravel\Horizon\Listeners\StoreJob;
use Predis\Client;
use Predis\Connection\NodeConnectionInterface;
use Predis\Response\ServerException;
use Redis;
use RuntimeException;
use WeakMap;

/** @internal Collect the stock listener's pending write for one synchronous dispatch. */
final class InlinePush
{
    /** @var WeakMap<DashboardPayload, self>|null */
    private static ?WeakMap $pending = null;

    /** @var WeakMap<object, array{string, ?string, float}>|null */
    private static ?WeakMap $proofs = null;

    /** @var WeakMap<object, int>|null Skip the extra key for busy monitoring sets. */
    private static ?WeakMap $cooldown = null;

    public ?string $emptyMonitoringKey = null;
    private bool $checkTags;
    private Connection $dashboard;
    private string $script;
    private array $keys;
    private array $args;

    public static function supportsDelay(mixed $delay): bool
    {
        // A custom clock or interval can run application code in availableAt()
        // that expects the pending write to have already happened.
        return $delay === null || is_int($delay) || (is_object($delay) && in_array($delay::class, [
            \DateTime::class, \DateTimeImmutable::class, \DateInterval::class,
            \Illuminate\Support\Carbon::class, \Carbon\Carbon::class, \Carbon\CarbonImmutable::class,
        ], true));
    }

    public static function eligible(Container $app): bool
    {
        $events = $app['events'];
        if ($events::class !== Dispatcher::class || ! function_exists('debug_backtrace') || $app->bound(StoreJob::class)
            || ! method_exists($events, 'getRawListeners')
            || ($events->getRawListeners()[JobPending::class] ?? []) !== [StoreJob::class]
            || count($events->getListeners(JobPending::class)) !== 1) {
            return false;
        }

        static $supported;
        if (! isset($supported)) {
            $file = (new \ReflectionClass(StoreJob::class))->getFileName();
            $supported = $file && is_readable($file)
                && hash_file('sha256', $file) === 'e0ff74df5b56b4270a0a1fce968f1673bd9abae1ab10776840fc3d05d70705e1';
        }

        return $supported;
    }

    public static function capture(DashboardPayload $payload, callable $dispatch, bool $checkTags = false): ?self
    {
        self::$pending ??= new WeakMap;
        $plan = self::$pending[$payload] = new self;
        $plan->checkTags = $checkTags;
        try {
            $dispatch();
        } finally {
            // Deferred events, fakes and nested pushes cannot consume another job's plan.
            unset(self::$pending[$payload]);
        }

        return isset($plan->dashboard) ? $plan : null;
    }

    public static function stage(DashboardPayload $payload, Connection $redis, string $script, array $keys, array $args): bool
    {
        $plan = self::$pending[$payload] ?? null;
        if (! $plan || count($keys) !== 3 || ($args[8] & 1) || $payload->frame() !== $args[5]) {
            return false;
        }

        // Container::extend can wrap an otherwise unbound listener or the
        // repository. Only defer a direct Dispatcher -> StoreJob -> pushed
        // call. A wrapper must see pending history as soon as pushed returns.
        $frames = debug_backtrace(DEBUG_BACKTRACE_IGNORE_ARGS | DEBUG_BACKTRACE_PROVIDE_OBJECT, 4);
        $listener = $frames[2]['object'] ?? null;
        if (! $listener || $listener::class !== StoreJob::class || $frames[2]['function'] !== 'handle'
            || ($frames[3]['class'] ?? null) !== Dispatcher::class) {
            return false;
        }

        $plan->dashboard = $redis;
        $plan->script = $script;
        $plan->keys = $keys;
        $plan->args = $args;

        return true;
    }

    /**
     * A matching Laravel connection name alone does not prove co-location.
     * Set a random short-lived key through Horizon. Verify it through the
     * queue inside the same script, before writing either copy of the frame.
     */
    private function proof(string $prefix): ?string
    {
        $client = $this->dashboard->client();
        self::$proofs ??= new WeakMap;
        $now = microtime(true);
        [$previous, $key, $until] = self::$proofs[$client] ?? [null, null, 0];
        if ($previous === $prefix && $now < $until) {
            return $key;
        }

        $key = $prefix.'idq:inline:'.bin2hex(random_bytes(16));
        // Back off if a selector denies SET or an operator removes the key.
        // The marker is disposable and does not contain any job data.
        self::$proofs[$client] = [$prefix, null, $now + 110];
        try {
            if ($client instanceof Redis) {
                $ok = $client->rawCommand('SET', $key, '1', 'NX', 'EX', 120);
            } else {
                $ok = $client->executeRaw(['SET', $key, '1', 'NX', 'EX', 120], $failed);
                if ($failed) {
                    return null;
                }
            }
        } catch (\RedisException|ServerException $error) {
            if (! str_starts_with($error->getMessage(), 'NOPERM ')) {
                throw $error;
            }

            return null;
        }
        if ($ok !== true && $ok !== 'OK') {
            return null;
        }
        self::$proofs[$client] = [$prefix, $key, $now + 110];

        return $key;
    }

    private function keys(Connection $redis): ?array
    {
        $prefix = PendingFrame::key($this->dashboard, '');
        if ($prefix === null || PendingFrame::key($redis, '') === null) {
            return null;
        }

        $queue = $redis->client();
        $history = $this->dashboard->client();
        if ($queue::class !== $history::class) {
            return null;
        }
        if ($queue instanceof Redis) {
            if ($queue->getHost() !== $history->getHost() || $queue->getPort() !== $history->getPort()
                || $queue->getDBNum() !== $history->getDBNum()
                || ! method_exists($queue, 'getAuth') || $queue->getAuth() !== $history->getAuth()
                || $queue->getMode() !== Redis::ATOMIC || $history->getMode() !== Redis::ATOMIC) {
                return null;
            }
        } elseif ($queue instanceof Client) {
            if (! $queue->getConnection() instanceof NodeConnectionInterface
                || ! $history->getConnection() instanceof NodeConnectionInterface) {
                return null;
            }
            $a = $queue->getConnection()->getParameters();
            $b = $history->getConnection()->getParameters();
            foreach (['scheme', 'host', 'port', 'path', 'database', 'username', 'password'] as $field) {
                if (($a->$field ?? null) !== ($b->$field ?? null)) {
                    return null;
                }
            }
        }

        $proof = $this->proof($prefix);

        if ($proof === null) {
            return null;
        }
        $keys = [$prefix.$this->keys[0], $prefix.$this->keys[1], $prefix.$this->keys[2], $proof];
        if ($this->checkTags) {
            if ((self::$cooldown[$history] ?? 0) > 0) {
                self::$cooldown[$history]--;
            } else {
                $keys[] = $prefix.'monitoring';
            }
        }

        return $keys;
    }

    public function checkedOn(Connection $connection): bool
    {
        return $connection === $this->dashboard && $this->emptyMonitoringKey !== null
            && PendingFrame::key($connection, 'monitoring') === $this->emptyMonitoringKey;
    }

    /** Return -1 only when the ordinary queue insertion still needs to run. */
    public function insert(Connection $redis, string $push, array $keys, string $id, string $body,
        int|string $initial, int $flags, ?int $availableAt = null): int
    {
        try {
            $extra = $this->keys($redis);
            if ($extra !== null && $this->args[5] === $body) {
                // Give each unmodified script its own arguments. Both use the
                // same body, but the Redis records have independent lifetimes.
                static $combined;
                $combined ??= "local function pending(KEYS, ARGV)\n".$this->script."\nend\n"
                    ."local function push(KEYS, ARGV)\n".$push."\nend\n".<<<'LUA'
if redis.pcall('exists', KEYS[9]) ~= 1 then return -1 end
pending({unpack(KEYS, 6, 8)}, ARGV)
local added = push({unpack(KEYS, 1, 5)}, {ARGV[11], ARGV[6], ARGV[12], ARGV[14] or '', ARGV[13]})
-- Only a successful insert and an explicit zero can satisfy the tag listener.
if added == 1 and KEYS[10] and redis.pcall('scard', KEYS[10]) == 0 then return 2 end
return added
LUA;
                $args = [...$this->args, $id, $initial, $flags];
                // Omit only for immediate jobs. A zero score still belongs
                // in the delayed set and must fire the migration event.
                if ($availableAt !== null) {
                    $args[] = (string) $availableAt;
                }
                $result = PendingFrame::push($redis, $combined, $keys, $extra, $args);
                if ($result === 2) {
                    $this->emptyMonitoringKey = $extra[4];

                    return 1;
                }
                if ($result === 1 && isset($extra[4])) {
                    self::$cooldown ??= new WeakMap;
                    self::$cooldown[$this->dashboard->client()] = 16;
                }
                if ($result !== -1) {
                    return $result;
                }
                $client = $this->dashboard->client();
                [$prefix, , $until] = self::$proofs[$client];
                self::$proofs[$client] = [$prefix, null, $until];
            }
        } catch (RuntimeException|ServerException $error) {
            // Only a definite key-list rejection precedes all writes. A Lua
            // error, disconnect or ambiguous reply must never re-enqueue.
            $message = $error->getMessage();
            if (! str_starts_with($message, 'NOPERM ') || ! str_contains($message, 'permissions to access')
                || str_contains($message, 'user_script')) {
                throw $error;
            }
            if (isset($extra[4])) {
                // Avoid repeatedly splitting publication when a selector
                // permits the original keys but excludes the monitoring set.
                self::$cooldown ??= new WeakMap;
                self::$cooldown[$this->dashboard->client()] = 16;
            }
        }

        Script::runArgs($this->dashboard, $this->script, 3, [...$this->keys, ...$this->args]);

        return -1;
    }
}
