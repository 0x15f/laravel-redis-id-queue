<?php

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use IdQueue\Compatibility\InspectsQueues;
use Illuminate\Queue\Attributes;
use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use Illuminate\Queue\InvalidPayloadException;
use Illuminate\Queue\RedisQueue;
use Illuminate\Support\Collection;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Events\JobPending;
use Laravel\Horizon\Events\JobPushed;
use Laravel\Horizon\Events\JobReleased;
use Laravel\Horizon\Events\JobReserved;
use Laravel\Horizon\Events\JobsMigrated;
use Laravel\Horizon\JobPayload;
use Laravel\Horizon\Stopwatch;
use LogicException;
use Throwable;

use function Illuminate\Support\enum_value;

final class IdQueue extends RedisQueue
{
    use InspectsQueues;
    use ReadsLegacyQueues;

    private const MAGIC_ACCESS = 1;
    // Keep the empty-class shortcut exclusive to classes with no attributes.
    private const OTHER_ATTRIBUTE = 1 << 10;

    // One integer per job class, regardless of how many attributes it declares.
    // New Laravel settings automatically use the framework's lookup.
    private const ATTRIBUTE_BITS = [
        Attributes\Backoff::class => 1 << 1,
        Attributes\CountCrashesAsExceptions::class => 1 << 2,
        Attributes\Delay::class => 1 << 3,
        Attributes\DeleteWhenMissingModels::class => 1 << 4,
        Attributes\FailOnTimeout::class => 1 << 5,
        Attributes\MaxExceptions::class => 1 << 6,
        Attributes\RetryFor::class => 1 << 7,
        Attributes\Timeout::class => 1 << 8,
        Attributes\Tries::class => 1 << 9,
    ];

    /** @var array<class-string, int> */
    private static array $jobAttributes = [];

    private Codec $codec;
    private bool $horizon;
    private bool $lazyEvents;
    private bool $lazyDispatch = false;
    private bool $migrationWindow = false;
    private bool $inlinePush = false;
    private bool $inlineTags = false;
    private ?array $completion = null;
    private bool $idleProbe = false;
    /** @var array<string, int> Consecutive empty polls, or a negative cooldown after an immediate miss. */
    private array $idlePolls = [];

    /** @internal */
    public function enableInlinePush(bool $tags = false): void
    {
        $this->inlinePush = true;
        $this->inlineTags = $tags;
    }

    /** @internal Only the package's own completion binding may run with the ACK. */
    public function enableInlineAck(array $completion): void
    {
        $this->completion = $completion;
    }

    public function setConfig(array $config)
    {
        if (! is_bool($config['notify'] ?? true)) {
            throw new \InvalidArgumentException('notify must be a boolean.');
        }
        if (($config['notify'] ?? true) === false && $this->blockFor !== null) {
            throw new \InvalidArgumentException('Disabling ID queue notifications requires block_for to be null.');
        }

        parent::setConfig($config);
        $this->configureMigration($config);
        $this->horizon = $config['driver'] === 'horizon-id';
        $this->idleProbe = $this->blockFor === null && ($config['idle_probe'] ?? false);
        $this->idlePolls = [];
        $this->lazyEvents = PHP_VERSION_ID >= 80400 && ($config['lazy_events'] ?? false);
        $this->migrationWindow = $this->horizon && ($config['migration_window'] ?? false);
        $this->lazyDispatch = ! $this->writeLegacy && ($config['lazy_dispatch'] ?? false) && DispatchEvents::supported();
        $this->codec = Codec::forConnection($config);

        return $this;
    }

    private function name($queue): string
    {
        $name = enum_value($queue) ?: $this->default;

        return method_exists($this, 'resolveQueue') ? $this->resolveQueue($name) : $name;
    }

    public function getQueue($queue)
    {
        return Store::key($this->name($queue));
    }

    protected function getQueueRedisKey($queue = null)
    {
        return $this->getQueue($queue);
    }

    private function store($queue): Store
    {
        return $this->resolvedStore($this->name($queue));
    }

    private function resolvedStore(string $name): Store
    {
        return new Store($this->getConnection(), Store::key($name),
            $this->config['mirror_bodies'] ?? false, $this->config['sparse_attempts'] ?? false,
            $this->config['notify'] ?? true);
    }

    /** Printable 128-bit identifiers. Older 32-character hex members remain opaque. */
    private static function identifier(): string
    {
        return strtr(substr(base64_encode(random_bytes(16)), 0, 22), '+/', '-_');
    }

    private function event(string $name, object $event): void
    {
        $this->container['events']->dispatch(
            $event->connection($this->getConnectionName())->queue($name)
        );
    }

    /**
     * Skip missing settings only. Let Laravel resolve actual attributes,
     * instance properties and magic accessors on every dispatch.
     */
    protected function getAttributeValue($target, string $attributeClass, ?string $property = null, $default = null)
    {
        if (is_object($target)) {
            $mask = self::$jobAttributes[$target::class] ?? self::indexJobAttributes($target::class);

            $missing = ! $mask || (isset(self::ATTRIBUTE_BITS[$attributeClass])
                && ($mask & (self::MAGIC_ACCESS | self::ATTRIBUTE_BITS[$attributeClass])) === 0);

            if ($missing && ! property_exists($target, $property ?? '')) {
                return $default;
            }
        }

        return parent::getAttributeValue($target, $attributeClass, $property, $default);
    }

    protected function getAttributeInstance($target, string $attributeClass, ?\ReflectionClass &$declaringClass = null)
    {
        if (is_object($target) && isset(self::$jobAttributes[$target::class], self::ATTRIBUTE_BITS[$attributeClass])
            && ! (self::$jobAttributes[$target::class] & self::ATTRIBUTE_BITS[$attributeClass])) {
            return null;
        }

        return parent::getAttributeInstance($target, $attributeClass, $declaringClass);
    }

    private static function indexJobAttributes(string $class): int
    {
        static $bits;
        $bits ??= array_change_key_case(self::ATTRIBUTE_BITS);
        $type = new \ReflectionClass($class);
        $mask = $type->hasMethod('__isset') || $type->hasMethod('__get') ? self::MAGIC_ACCESS : 0;

        do {
            // Match Laravel's search through each class and its direct traits.
            foreach ([$type, ...$type->getTraits()] as $source) {
                foreach ($source->getAttributes() as $attribute) {
                    $mask |= $bits[strtolower($attribute->getName())] ?? self::OTHER_ATTRIBUTE;
                }
            }
        } while ($type = $type->getParentClass());

        if (count(self::$jobAttributes) >= 128) {
            self::$jobAttributes = [];
        }

        return self::$jobAttributes[$class] = $mask;
    }

    protected function createPayloadArray($job, $queue, $data = '')
    {
        // RedisQueue generates a second random ID. We already use the UUID
        // for Horizon, and each dispatch has a separate private Redis member.
        $value = is_object($job)
            ? $this->createObjectPayload($job, $queue)
            : $this->createStringPayload($job, $queue, $data);
        $value['id'] = $value['uuid'] ?? $this->getRandomId();
        $value['attempts'] = 0;

        return $value;
    }

    private function requireEncrypter($job): void
    {
        if (is_object($job) && $this->jobShouldBeEncrypted($job)
            && ! $this->container->bound(\Illuminate\Contracts\Encryption\Encrypter::class)) {
            throw new LogicException('An encrypted queue job requires a Laravel encrypter.');
        }
    }

    public function push($job, $data = '', $queue = null)
    {
        $this->requireEncrypter($job);
        if ($this->writeLegacy) {
            return $this->legacy()->push($job, $data, $queue);
        }

        return $this->dispatchToStore($job, $data, $queue, null);
    }

    public function later($delay, $job, $data = '', $queue = null)
    {
        $this->requireEncrypter($job);
        if ($this->writeLegacy) {
            return $this->legacy()->later($delay, $job, $data, $queue);
        }

        return $this->dispatchToStore($job, $data, $queue, $delay);
    }

    public function usesLazyDispatch(): bool
    {
        return $this->lazyDispatch;
    }

    // The framework still owns transaction callbacks, rollback and event order.
    // Only replace the two string-consuming steps for deferred snapshots.
    protected function raiseJobQueueingEvent($queue, $job, $payload, $delay)
    {
        if (! $payload instanceof EventJson) {
            parent::raiseJobQueueingEvent($queue, $job, $payload, $delay);
        } elseif ($this->container->bound('events')) {
            $delay = $delay === null ? null : $this->secondsUntil($delay);
            $this->container['events']->dispatch(DispatchEvents::make(
                new JobQueueing($this->connectionName, $queue, $job, '', $delay), $payload
            ));
        }
    }

    protected function raiseJobQueuedEvent($queue, $jobId, $job, $payload, $delay)
    {
        if (! $payload instanceof EventJson) {
            parent::raiseJobQueuedEvent($queue, $jobId, $job, $payload, $delay);
        } elseif ($this->container->bound('events')) {
            $delay = $delay === null ? null : $this->secondsUntil($delay);
            $this->container['events']->dispatch(DispatchEvents::make(
                new JobQueued($this->connectionName, $queue, $jobId, $job, '', $delay), $payload
            ));
        }
    }

    private function dispatchToStore($job, $data, $queue, $delay)
    {
        $key = $this->getQueue($queue);
        $decoded = null;
        if (is_object($job) && ! $job instanceof \Closure) {
            // Keep Laravel's original JSON for events. Reuse the array
            // only when JSON would round-trip it unchanged.
            $value = $this->createPayloadArray($job, $key, $data);
            $value['delay'] = isset($delay) ? $this->secondsUntil($delay) : null;
            // Only scalar metadata can safely pass through the splice path.
            // In particular, never invoke a hook's JsonSerializable object twice.
            $command = is_array($value['data'] ?? null) ? ($value['data']['command'] ?? null) : null;
            $reuse = is_string($command) && strlen($command) >= 16384
                && ($this->lazyDispatch || ! str_starts_with($command, 'O:'))
                ? self::canReusePayload($value) : null;
            unset($command);
            $json = $this->lazyDispatch && $reuse ? EventJson::capture($value, JSON_UNESCAPED_UNICODE) : null;
            $json ??= $reuse ? EventJson::encode($value, throw: false) : json_encode($value, JSON_UNESCAPED_UNICODE);
            if ($json === false) {
                throw new InvalidPayloadException(sprintf(
                    'Unable to JSON encode payload for job [%s] on queue [%s]. Error (%d): %s',
                    $value['displayName'] ?? 'unknown', $key, json_last_error(), json_last_error_msg()
                ), $value);
            }
            if ($json instanceof EventJson || ($reuse ?? self::canReusePayload($value))) {
                $decoded = $value;
            }
            unset($value);
        } else {
            $json = $this->createPayload($job, $key, $data, $delay);
        }

        try {
            return $this->enqueueUsing($job, $json, $queue, $delay,
                function ($json, $queue, $delay) use ($job, &$decoded) {
                    return $this->write($json, $queue, $delay, $job, $decoded);
                }
            );
        } finally {
            // After commit, rebuild from the immutable snapshot alone.
            $decoded = null;
        }
    }

    private static function canReusePayload(array $payload, bool $topLevel = true): bool
    {
        // Hooks may add objects, references, floats or nested metadata that
        // JSON normalizes. In those cases use the framework's JSON snapshot.
        foreach ($payload as $key => $value) {
            // Horizon's array_merge can renumber top-level integer keys.
            if (($topLevel && is_int($key)) || \ReflectionReference::fromArrayElement($payload, $key)) {
                return false;
            }
            if ($value === null || is_string($value) || is_int($value) || is_bool($value)) {
                continue;
            }
            if (! $topLevel || $key !== 'data' || ! is_array($value) || ! self::canReusePayload($value, false)) {
                return false;
            }
        }

        return true;
    }

    public function pushRaw($payload, $queue = null, array $options = [])
    {
        if ($this->writeLegacy) {
            return $this->legacy()->pushRaw($payload, $queue, $options);
        }

        return $this->write($payload, $queue, null, null);
    }

    private function write($json, $queue, $delay, $job, ?array &$decoded = null)
    {
        // Release the callback's copy before Horizon adds tags and timestamps.
        $value = $decoded;
        $decoded = null;
        if ($json instanceof EventJson) {
            $json = $value === null ? $json->value() : null;
        }
        if ($this->horizon) {
            $reuseJson = $value !== null;
            $prepared = new PendingPayload($reuseJson ? '{}' : $json);
            if ($reuseJson) {
                $prepared->decoded = $value;
            }
            $prepared->prepare($job);
            $value = $prepared->decoded;
        } elseif ($value === null) {
            $value = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
        }

        if (! isset($value['job'])) {
            throw new LogicException('Expected a Laravel queue payload.');
        }

        $body = $this->codec->encode($value);
        // queue:retry reuses a UUID. Reset its previous dashboard state
        // before making the retry visible to another worker.
        // Resolve at write time (including after commit). Listener changes
        // to the route must not split an enqueue across queues.
        $name = $this->name($queue);
        $source = null;
        $inline = null;
        $publishFirst = $job !== null && ($this->config['dashboard_receipts'] ?? false);
        if ($this->horizon) {
            $snapshot = $this->lazyEvents ? EventJson::capture($value) : null;
            $prepared = $snapshot?->pushed($value) ?? $prepared->materialize($reuseJson ? $json : null);
            $event = new JobPending('{}');
            $event->payload = $snapshot?->dashboard($value, $this->getConnectionName(), $name, $body, $job === null)
                ?? new DashboardPayload($prepared, $this->getConnectionName(), $name, $body, $job === null);
            if (! $publishFirst) {
                $pending = $event->payload;
                if ($this->inlinePush && is_object($job) && InlinePush::supportsDelay($delay)
                    && strlen($body) <= 1048576 && $this->connection === config('horizon.use', 'default')
                    && InlinePush::eligible($this->container)) {
                    $inline = InlinePush::capture($pending, fn () => $this->event($name, $event),
                        $this->inlineTags && ! empty($value['tags']) && is_array($value['tags'])
                            && HorizonTags::canCheckInRedis($value['tags']) ? $value['tags'] : []);
                } else {
                    $this->event($name, $event);
                }
                $source = $pending->pendingKey();
            }
        }

        $this->resolvedStore($name)->push(
            self::identifier(), $body, (int) ($value['attempts'] ?? 0),
            $delay === null ? null : $this->availableAt($delay), $source, $inline
        );

        if ($this->horizon) {
            if ($publishFirst) {
                // Publish only after enqueue. A fast worker may already have reserved it.
                $this->event($name, $event);
            }
            $event = new JobPushed('{}');
            $event->payload = $prepared;
            if ($inline?->monitoringKey !== null) {
                InlinePushTags::dispatch($this->container['events'], $event, $inline, fn () => $this->event($name, $event));
            } else {
                $this->event($name, $event);
            }
        }

        return $value['id'] ?? $value['uuid'] ?? null;
    }

    public function bulk($jobs, $data = '', $queue = null)
    {
        foreach ($jobs as $job) {
            $delay = is_object($job) && method_exists(RedisQueue::class, 'getAttributeValue')
                ? $this->getAttributeValue($job, Attributes\Delay::class, 'delay')
                : ($job->delay ?? null);
            $delay === null
                ? $this->push($job, $data, $queue)
                : $this->later($delay, $job, $data, $queue);
        }
    }

    public function pop($queue = null, $index = 0)
    {
        return $this->readLegacy ? $this->popEither($queue, $index) : $this->popId($queue, $index);
    }

    private function publishMigration(string $name, array &$due, bool $canReuse): ?\Closure
    {
        if (! $this->horizon || ! $due) {
            return null;
        }

        // JobsMigrated normally decodes every JSON string. We already have
        // the arrays and need JSON only for listeners using the raw value.
        $migration = new JobsMigrated([]);
        $reuse = null;
        $lazy = ($this->config['lazy_migrations'] ?? false) && count($due) > 1;
        $eligible = null;
        // Release each wire frame before building its Horizon JSON.
        for ($i = 0, $count = count($due); $i < $count; $i++) {
            // Preserve same-poll reuse for the first job. Check the listener
            // only once we see a large expanded frame, outside codec recovery.
            $defer = $lazy && ! ($i === 0 && $canReuse) && strlen($due[$i][0]) >= 12
                && unpack('N', $due[$i][0], 4)[1] >= 4096
                && ($eligible ??= MigrationPayload::eligible($this->container));
            try {
                $attempts = (int) $due[$i][1];
                $eager = null;
                if ($defer) {
                    $deferred = MigrationPayload::capture($this->codec, $due[$i][0], $attempts,
                        $this->getConnectionName(), $name, $eager);
                    if ($deferred !== null) {
                        $migration->payloads->push($deferred);
                        unset($due[$i]);
                        continue;
                    }
                }
                $payload = new JobPayload('{}');
                if ($i === 0 && $canReuse) {
                    [$payload->decoded, $reuse] = $this->codec->decodeMigrating($due[$i][0]);
                } else {
                    $payload->decoded = $eager ?? $this->codec->decode($due[$i][0]);
                }
                if (($payload->decoded['attempts'] ?? null) !== $attempts) {
                    $payload->decoded['attempts'] = $attempts;
                }
                unset($due[$i]);
                $flags = JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE;
                $snapshot = $this->lazyEvents ? EventJson::capture($payload->decoded, $flags) : null;
                if ($snapshot !== null) {
                    $migration->payloads->push($snapshot->dashboard($payload->decoded, $this->getConnectionName(), $name));
                } else {
                    $payload->value = EventJson::encode($payload->decoded);
                    $migration->payloads->push(new DashboardPayload($payload, $this->getConnectionName(), $name));
                }
            } catch (Throwable $error) {
                // A corrupt body will be quarantined on reservation.
                if ($i === 0) {
                    $reuse = null;
                }
                report($error);
            }
        }
        $this->event($name, $migration);

        return $reuse;
    }

    private function popId($queue, $index)
    {
        $name = $this->name($queue);
        $store = $this->resolvedStore($name);
        $window = $this->migrationWindow ? MigrationWindow::take($this->codec, $name, $this->getConnection()) : null;
        $expected = $window?->next();
        if ($this->idleProbe) {
            $streak = $this->idlePolls[$name] ?? 0;
            if ($streak >= 2 && $streak < 32 && $store->stillIdle()) {
                $this->idlePolls[$name]++;
                if ($index === 0) {
                    $this->secondaryQueueHadJob = false;
                }

                return null;
            }
        }
        $now = $this->currentTime();
        $token = self::identifier();
        $item = $store->poll(
            $token, $now + $this->retryAfter, $now, max(1, $this->migrationBatchSize), $this->horizon,
            optimizeMigration: true, migrated: $expected, idle: $idle
        );
        if ($this->idleProbe && ($idle || $streak)) {
            $this->recordPoll($name, $streak, $idle);
        }
        if (isset($item['migrated'])) {
            $first = $item['first'] ?? null;
            if ($this->migrationWindow && $first !== null) {
                $window = isset($item['migrated'][1])
                    ? MigrationWindow::capture($name, $this->getConnection(), $item['migrated']) : null;
                $expected = $first;
            } elseif ($window) {
                $window->append($item['migrated']);
            }
            $reuse = $this->publishMigration($name, $item['migrated'], $first !== null);
            unset($item);
            $item = $store->reserve($token, $this->currentTime() + $this->retryAfter, $first ?? $expected);
            // Another worker may have won the first reservation. Discard
            // the snapshot before blocking or decoding a different frame.
            if ($item === null || $item[1] !== $first) {
                unset($reuse);
            }
            unset($first);
        }
        if (isset($window) && ($item[1] ?? null) === $expected) {
            $window->keep($this->codec);
        }
        unset($window, $expected);

        $block = $index === 0 && ! $this->secondaryQueueHadJob;
        if ($index === 0) {
            $this->secondaryQueueHadJob = false;
        }

        if (! $item && $block && $this->blockFor !== null && $store->block($this->blockFor)) {
            $item = $store->reserve($token, $this->currentTime() + $this->retryAfter);
        }
        if (! $item) {
            return null;
        }

        if ($index > 0) {
            $this->secondaryQueueHadJob = true;
        }

        [$id, $body, $attempts] = $item;
        unset($item);
        try {
            $value = isset($reuse) ? $reuse() : null;
            unset($reuse);
            $value ??= $store->decode($this->codec, $id, $token, $body);
            unset($body);
            $value['attempts'] = (int) $attempts;
        } catch (\UnexpectedValueException|\LengthException $error) {
            $store->quarantine($id, $token);
            throw $error;
        } catch (Throwable $error) {
            $store->defer($id, $token, $this->currentTime() + 60);
            throw $error;
        }

        $job = new Job($this->container, $this, $value, $this->connectionName,
            enum_value($queue) ?: $this->default, $id, $token, $name);
        if ($this->horizon) {
            try {
                try {
                    $this->reservedEvent($name, new JobReserved('{}'), $job);
                } finally {
                    if ($this->container->resolved(Stopwatch::class)) {
                        $job->horizonTimer = $this->container->make(Stopwatch::class)->timers[$job->getJobId()] ?? null;
                    }
                }
            } catch (Throwable $error) {
                $this->forgetTimer($job);
                $store->defer($id, $token, $this->currentTime() + 60);
                throw $error;
            }
        }

        return $job;
    }

    private function recordPoll(string $name, int $streak, bool $idle): void
    {
        if ($streak < 0) {
            $this->idlePolls[$name] = $streak + 1;
        } elseif ($idle && strlen($name) <= 256) {
            // Bound the hint table for workers that rotate tenant queues.
            if (count($this->idlePolls) >= 64 && ! isset($this->idlePolls[$name])) {
                $this->idlePolls = [];
            }
            // Force a full poll after every 30 consecutive successful probes.
            $this->idlePolls[$name] = $streak === 32 ? 2 : $streak + 1;
        } elseif ($streak === 2) {
            // The first probe since the last full poll cost an extra round trip.
            $this->idlePolls[$name] = -16;
        } else {
            unset($this->idlePolls[$name]);
        }
    }

    private function reservedEvent(string $name, object $event, Job $job): void
    {
        $this->prepareReserved($name, $event, $job);
        $this->event($name, $event);
    }

    private function prepareReserved(string $name, object $event, Job $job): void
    {
        $data = array_replace($job->payload(), ['attempts' => $job->attempts()]);
        $snapshot = $this->lazyEvents ? $job->eventJson() : null;
        if ($snapshot !== null) {
            $event->payload = $snapshot->dashboard($data, $this->getConnectionName(), $name);
        } else {
            $event->payload->value = $job->getReservedJob();
            $event->payload->decoded = $data;
            $event->payload = new DashboardPayload($event->payload, $this->getConnectionName(), $name);
        }
    }

    private function receipts(string $name): ?DashboardReceipts
    {
        return ($this->config['dashboard_receipts'] ?? false)
            ? new DashboardReceipts($this->getConnection(), Store::key($name))
            : null;
    }

    public function repairDashboard($queue = null, int $limit = 50): int
    {
        $receipts = $this->receipts($this->name($queue)) ?? throw new LogicException('Enable dashboard_receipts first.');

        return $receipts->replay($limit, $this->currentTime());
    }

    // A retry can run on another process. Drop the releasing worker's
    // timer without touching a newer reservation that shares its UUID.
    private function forgetTimer(Job $job): void
    {
        if ($job->horizonTimer === null) {
            return;
        }

        $watch = $this->container->make(Stopwatch::class);
        $id = $job->getJobId();
        if (($watch->timers[$id] ?? null) === $job->horizonTimer) {
            $watch->forget($id);
        }
    }

    public function deleteReserved($queue, $job)
    {
        if ($job->acknowledged) {
            return;
        }

        try {
            $name = $job->reservationQueue ?? $this->name($queue);
            $receipts = $this->receipts($name);
            $inline = null;
            if ($this->completion !== null && $this->horizon && ! $receipts && ! $job->hasFailed()
                && $this->connection === config('horizon.use', 'default')) {
                try {
                    $event = (new JobDeleted($job, '{}'))->connection($this->getConnectionName())->queue($name);
                    $this->prepareReserved($name, $event, $job);
                    $inline = InlineAck::prepare($this->container, $this->completion, $this->getConnection(), $event);
                } catch (Throwable) {
                    // A dashboard outage must not prevent the ordinary ACK.
                    // The normal listener will perform the update after it.
                }
                if ($inline === null) {
                    unset($event);
                }
            }
            $job->acknowledged = $this->resolvedStore($name)->ack(
                $job->member, $job->token, $receipts ? DashboardReceipts::header($job) : null,
                $receipts ? $this->currentTime() + 60 : 0, $inline
            );
            if ($job->acknowledged && $this->horizon) {
                if ($inline !== null) {
                    $inline->dispatch($event, $this->container['events']);

                    return;
                }
                $this->reservedEvent($name, new JobDeleted($job, '{}'), $job);
                // For failures the separate JobFailed event runs after delete().
                if (! $job->hasFailed()) {
                    $receipts?->forget($job->member);
                }
            }
        } finally {
            $this->forgetTimer($job);
        }
    }

    public function deleteAndRelease($queue, $job, $delay)
    {
        try {
            $name = $job->reservationQueue ?? $this->name($queue);
            if ($this->resolvedStore($name)->release($job->member, $job->token, $this->availableAt($delay)) && $this->horizon) {
                $this->reservedEvent($name, new JobReleased('{}', $delay), $job);
            }
        } finally {
            $this->forgetTimer($job);
        }
    }

    public function size($queue = null)
    {
        return array_sum($this->store($queue)->counts()) + ($this->readLegacy ? $this->legacy()->size($queue) : 0);
    }

    public function readyNow($queue = null)
    {
        return $this->pendingSize($queue);
    }

    public function clear($queue = null)
    {
        if ($this->readLegacy) {
            throw new LogicException('Queue clearing is disabled while reading both formats.');
        }

        return $this->store($queue)->clear();
    }

    public function creationTimeOfOldestPendingJob($queue = null)
    {
        $body = $this->store($queue)->oldest();

        $time = $body === null ? null : ($this->codec->decode($body)['createdAt'] ?? null);
        $legacy = $this->readLegacy ? $this->legacy()->creationTimeOfOldestPendingJob($queue) : null;

        return $legacy === null ? $time : min($time ?? $legacy, $legacy);
    }

    private function inspect($queue, string $state): Collection
    {
        // Do not hold the complete Redis reply alongside the expanded
        // collection. Release each pair before constructing the next job.
        $name = $this->name($queue);
        $rows = $this->resolvedStore($name)->inspect($state);
        $jobs = new Collection;
        for ($i = 0, $count = count($rows); $i < $count; $i++) {
            $value = $this->codec->decode($rows[$i][0]);
            $value['attempts'] = (int) $rows[$i][1];
            unset($rows[$i]);
            $jobs->push(Framework::inspected($value, $name));
        }

        return $this->readLegacy ? $jobs->concat($this->inspectLegacy($queue, $state)) : $jobs;
    }

    public function pendingJobs($queue = null): Collection
    {
        return $this->inspect($queue, 'pending');
    }

    public function delayedJobs($queue = null): Collection
    {
        return $this->inspect($queue, 'delayed');
    }

    public function reservedJobs($queue = null): Collection
    {
        return $this->inspect($queue, 'reserved');
    }

    protected function allQueueNames(): Collection
    {
        $names = $this->scanNames(false);

        return $this->readLegacy ? $names->merge($this->scanNames(true, $names->flip()->all()))->unique()->values() : $names;
    }

    private function scanNames(bool $legacy, array $known = []): Collection
    {
        $redis = $this->getConnection();
        $client = $redis->client();
        $native = $client instanceof \Redis || $client instanceof \RedisCluster;
        $prefix = $native ? (string) $client->getOption(\Redis::OPT_PREFIX) : (string) $client->getOptions()->prefix;
        $autoPrefix = $native && defined('Redis::SCAN_PREFIX') && $client->getOption(\Redis::OPT_SCAN) === \Redis::SCAN_PREFIX;
        // A queue can have only never-reserved jobs and no attempt counters.
        // Match the actual work indexes, even while a body is being repaired.
        $match = ($autoPrefix ? '' : addcslashes($prefix, '\\*?[]')).($legacy ? 'queues:*' : 'idq:{*}*');

        // Laravel advances PhpRedis Cluster cursors across primaries. Predis
        // routes SCAN to a single node, so walk its primary clients directly.
        $nodes = $redis instanceof \Illuminate\Redis\Connections\PredisClusterConnection ? $client : [$redis];
        $names = [];
        foreach ($nodes as $node) {
            $cursor = $native && version_compare(phpversion('redis'), '6.1.0', '>=') ? null : 0;
            do {
                $result = $node->scan($cursor, ['match' => $match, 'count' => 500]);
                if (! $result) {
                    break;
                }
                [$cursor, $keys] = $result;
                foreach ($keys as $key) {
                    if (! str_starts_with($key, $prefix)) {
                        continue;
                    }
                    $key = substr($key, strlen($prefix));
                    if ($legacy && preg_match('/^queues:(.+?)(?::(?:delayed|reserved|notify))?$/D', $key, $m)) {
                        $name = $m[1];
                        if (Framework::isCluster($redis) && ! isset($known[$name]) && preg_match('/^\{([^{}]+)\}$/D', $name, $wrapped)) {
                            $name = $wrapped[1];
                        }
                        $names[$name] = true;
                    } elseif (! $legacy && preg_match('/^idq:\{([^{}]+)\}(?::(?:delayed|reserved|attempts))?$/D', $key, $m)) {
                        $names[rawurldecode($m[1])] = true;
                    }
                }
            } while ($cursor !== null && (string) $cursor !== '0');
        }

        return collect(array_keys($names));
    }

    public function migrateExpiredJobs($from, $to)
    {
        throw new LogicException('ID queues migrate both expiry sets together on pop.');
    }
}
