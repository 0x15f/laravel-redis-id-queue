<?php

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use IdQueue\Compatibility\InspectsQueues;
use Illuminate\Queue\Attributes\Delay;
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

    private Codec $codec;
    private bool $horizon;

    public function setConfig(array $config)
    {
        parent::setConfig($config);
        $this->configureMigration($config);
        $this->horizon = $config['driver'] === 'horizon-id';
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
        return 'idq:{'.rawurlencode($this->name($queue)).'}';
    }

    protected function getQueueRedisKey($queue = null)
    {
        return $this->getQueue($queue);
    }

    private function store($queue): Store
    {
        return new Store($this->getConnection(), $this->getQueue($queue), (bool) ($this->config['mirror_bodies'] ?? false));
    }

    private function event($queue, object $event): void
    {
        $this->container['events']->dispatch(
            $event->connection($this->getConnectionName())->queue($this->name($queue))
        );
    }

    protected function createPayloadArray($job, $queue, $data = '')
    {
        $value = parent::createPayloadArray($job, $queue, $data);
        $value['id'] = $value['uuid'] ?? $value['id'];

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

    private function dispatchToStore($job, $data, $queue, $delay)
    {
        // Laravel queueing events and Horizon still expect their JSON API.
        $json = $this->createPayload($job, $this->getQueue($queue), $data, $delay);

        return $this->enqueueUsing($job, $json, $queue, $delay,
            fn ($json, $queue, $delay) => $this->write($json, $queue, $delay, $job)
        );
    }

    public function pushRaw($payload, $queue = null, array $options = [])
    {
        if ($this->writeLegacy) {
            return $this->legacy()->pushRaw($payload, $queue, $options);
        }

        return $this->write($payload, $queue, null, null);
    }

    private function write($json, $queue, $delay, $job)
    {
        if ($this->horizon) {
            $prepared = (new JobPayload($json))->prepare($job);
            $json = $prepared->value;
            $value = $prepared->decoded;
        } else {
            $value = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
        }

        if (! isset($value['job'])) {
            throw new LogicException('Expected a Laravel queue payload.');
        }

        $body = $this->codec->encode($value);
        // queue:retry reuses a UUID. Reset its previous dashboard state
        // before making the retry visible to another worker.
        $publishFirst = $job !== null && ($this->config['dashboard_receipts'] ?? false);
        if ($this->horizon) {
            $event = new JobPending('{}');
            $event->payload = new DashboardPayload($prepared, $this->getConnectionName(), $this->name($queue), $body, $job === null);
            if (! $publishFirst) {
                $this->event($queue, $event);
            }
        }

        $this->store($queue)->push(
            bin2hex(random_bytes(16)), $body, (int) ($value['attempts'] ?? 0),
            $delay === null ? null : $this->availableAt($delay)
        );

        if ($this->horizon) {
            if ($publishFirst) {
                // Publish only after enqueue. A fast worker may already have reserved it.
                $this->event($queue, $event);
            }
            $event = new JobPushed('{}');
            $event->payload = $prepared;
            $this->event($queue, $event);
        }

        return $value['id'] ?? $value['uuid'] ?? null;
    }

    public function bulk($jobs, $data = '', $queue = null)
    {
        foreach ($jobs as $job) {
            $delay = is_object($job) && method_exists($this, 'getAttributeValue')
                ? $this->getAttributeValue($job, Delay::class, 'delay')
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

    private function popId($queue, $index)
    {
        $store = $this->store($queue);
        $due = $store->migrate($this->currentTime(), max(1, $this->migrationBatchSize), $this->horizon);

        if ($this->horizon && $due) {
            $events = [];
            foreach ($due as $pair) {
                try {
                    $events[] = $this->expanded($pair);
                } catch (Throwable $error) {
                    // A corrupt body will be quarantined on reservation.
                    report($error);
                }
            }
            $migration = new JobsMigrated($events);
            $migration->payloads = $migration->payloads->map(fn ($payload) =>
                new DashboardPayload($payload, $this->getConnectionName(), $this->name($queue))
            );
            $this->event($queue, $migration);
        }

        $block = $index === 0 && ! $this->secondaryQueueHadJob;
        if ($index === 0) {
            $this->secondaryQueueHadJob = false;
        }

        $token = bin2hex(random_bytes(16));
        $item = $store->reserve($token, $this->currentTime() + $this->retryAfter);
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
        try {
            $value = $store->decode($this->codec, $id, $token, $body);
            $value['attempts'] = (int) $attempts;
        } catch (\UnexpectedValueException|\LengthException $error) {
            $store->quarantine($id, $token);
            throw $error;
        } catch (Throwable $error) {
            $store->defer($id, $token, $this->currentTime() + 60);
            throw $error;
        }

        $job = new Job($this->container, $this, $value, $this->connectionName,
            enum_value($queue) ?: $this->default, $id, $token);
        if ($this->horizon) {
            try {
                try {
                    $this->reservedEvent($queue, new JobReserved('{}'), $job);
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

    private function reservedEvent($queue, object $event, Job $job): void
    {
        $event->payload->value = $job->getReservedJob();
        $event->payload->decoded = array_replace($job->payload(), ['attempts' => $job->attempts()]);
        $event->payload = new DashboardPayload($event->payload, $this->getConnectionName(), $this->name($queue));
        $this->event($queue, $event);
    }

    private function receipts($queue): ?DashboardReceipts
    {
        return ($this->config['dashboard_receipts'] ?? false)
            ? new DashboardReceipts($this->getConnection(), $this->getQueue($queue))
            : null;
    }

    public function repairDashboard($queue = null, int $limit = 50): int
    {
        $receipts = $this->receipts($queue) ?? throw new LogicException('Enable dashboard_receipts first.');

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
            $receipts = $this->receipts($queue);
            $job->acknowledged = $this->store($queue)->ack(
                $job->member, $job->token, $receipts ? DashboardReceipts::header($job) : null, $this->currentTime() + 60
            );
            if ($job->acknowledged && $this->horizon) {
                $this->reservedEvent($queue, new JobDeleted($job, '{}'), $job);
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
            if ($this->store($queue)->release($job->member, $job->token, $this->availableAt($delay)) && $this->horizon) {
                $this->reservedEvent($queue, new JobReleased('{}', $delay), $job);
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

    private function expanded(array $pair): string
    {
        $value = $this->codec->decode($pair[0]);
        $value['attempts'] = (int) $pair[1];

        return json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE);
    }

    private function inspect($queue, string $state): Collection
    {
        $jobs = collect($this->store($queue)->inspect($state))
            ->map(fn ($pair) => Framework::inspected($this->expanded($pair), $this->name($queue)));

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
        // The attempts hash still identifies a queue during body repair.
        $match = ($autoPrefix ? '' : addcslashes($prefix, '\\*?[]')).($legacy ? 'queues:*' : 'idq:*:attempts');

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
                    } elseif (! $legacy && preg_match('/^idq:\{([^{}]+)\}:attempts$/D', $key, $m)) {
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
