<?php

namespace IdQueue;

use Illuminate\Queue\Attributes\Delay;
use Illuminate\Queue\Jobs\InspectedJob;
use Illuminate\Queue\RedisQueue;
use Illuminate\Support\Collection;
use Laravel\Horizon\Events\JobDeleted;
use Laravel\Horizon\Events\JobPending;
use Laravel\Horizon\Events\JobPushed;
use Laravel\Horizon\Events\JobReleased;
use Laravel\Horizon\Events\JobReserved;
use Laravel\Horizon\Events\JobsMigrated;
use Laravel\Horizon\JobPayload;
use LogicException;
use Throwable;

use function Illuminate\Support\enum_value;

final class IdQueue extends RedisQueue
{
    private Codec $codec;
    private bool $horizon;

    public function setConfig(array $config)
    {
        parent::setConfig($config);
        $this->horizon = $config['driver'] === 'horizon-id';
        $this->codec = new Codec($config['codec'] ?? 'zstd', $config['threshold'] ?? 1024);

        return $this;
    }

    private function name($queue): string
    {
        return $this->resolveQueue(enum_value($queue) ?: $this->default);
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
        return new Store($this->getConnection(), $this->getQueue($queue));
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

    public function push($job, $data = '', $queue = null)
    {
        return $this->dispatchToStore($job, $data, $queue, null);
    }

    public function later($delay, $job, $data = '', $queue = null)
    {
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
        if ($this->horizon) {
            $event = new JobPending('{}');
            $event->payload = new DashboardPayload($prepared, $this->getConnectionName(), $this->name($queue), $body);
            $this->event($queue, $event);
        }

        $this->store($queue)->push(
            bin2hex(random_bytes(16)), $body, (int) ($value['attempts'] ?? 0),
            $delay === null ? null : $this->availableAt($delay)
        );

        if ($this->horizon) {
            $event = new JobPushed('{}');
            $event->payload = $prepared;
            $this->event($queue, $event);
        }

        return $value['id'] ?? $value['uuid'] ?? null;
    }

    public function bulk($jobs, $data = '', $queue = null)
    {
        foreach ($jobs as $job) {
            $delay = is_object($job) ? $this->getAttributeValue($job, Delay::class, 'delay') : null;
            $this->dispatchToStore($job, $data, $queue, $delay);
        }
    }

    public function pop($queue = null, $index = 0)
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
            $this->event($queue, new JobsMigrated($events));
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
            $value = $this->codec->decode($body);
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
            $this->reservedEvent($queue, new JobReserved('{}'), $job);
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

    public function deleteReserved($queue, $job)
    {
        $job->acknowledged = $this->store($queue)->ack($job->member, $job->token);
        if ($job->acknowledged && $this->horizon) {
            $this->reservedEvent($queue, new JobDeleted($job, '{}'), $job);
        }
    }

    public function deleteAndRelease($queue, $job, $delay)
    {
        if ($this->store($queue)->release($job->member, $job->token, $this->availableAt($delay)) && $this->horizon) {
            $this->reservedEvent($queue, new JobReleased('{}', $delay), $job);
        }
    }

    public function size($queue = null)
    {
        return array_sum($this->store($queue)->counts());
    }

    public function readyNow($queue = null)
    {
        return $this->pendingSize($queue);
    }

    public function clear($queue = null)
    {
        return $this->store($queue)->clear();
    }

    public function creationTimeOfOldestPendingJob($queue = null)
    {
        $body = $this->store($queue)->oldest();

        return $body === null ? null : ($this->codec->decode($body)['createdAt'] ?? null);
    }

    private function expanded(array $pair): string
    {
        $value = $this->codec->decode($pair[0]);
        $value['attempts'] = (int) $pair[1];

        return json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE);
    }

    private function inspect($queue, string $state): Collection
    {
        return collect($this->store($queue)->inspect($state))
            ->map(fn ($pair) => InspectedJob::fromPayload($this->expanded($pair), queue: $this->name($queue)));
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
        $redis = $this->getConnection();
        $match = 'idq:*:bodies';
        $cursor = null;
        if ($redis->client() instanceof \Redis) {
            $client = $redis->client();
            if (! defined('Redis::SCAN_PREFIX') || $client->getOption(\Redis::OPT_SCAN) !== \Redis::SCAN_PREFIX) {
                $match = $client->_prefix($match);
            }
        } else {
            $match = (string) $redis->client()->getOptions()->prefix.$match;
        }

        $names = [];
        do {
            $result = $redis->scan($cursor, ['match' => $match, 'count' => 500]);
            if (! $result) {
                break;
            }
            [$cursor, $keys] = $result;
            foreach ($keys as $key) {
                if (preg_match('/idq:\{([^{}]+)\}:bodies$/D', $key, $m)) {
                    $names[rawurldecode($m[1])] = true;
                }
            }
        } while ((string) $cursor !== '0');

        return collect(array_keys($names));
    }

    public function migrateExpiredJobs($from, $to)
    {
        throw new LogicException('ID queues migrate both expiry sets together on pop.');
    }
}
