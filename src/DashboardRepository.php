<?php

namespace IdQueue;

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Redis\Factory;
use Illuminate\Support\Collection;
use Laravel\Horizon\JobPayload;
use Laravel\Horizon\Repositories\RedisJobRepository;

/**
 * Preserve Horizon's indexes and JSON API alongside binary dashboard records.
 * The internal attempt counter orders events from concurrent workers.
 */
final class DashboardRepository extends RedisJobRepository
{
    private Codec $reader;

    public function __construct(Factory $redis)
    {
        parent::__construct($redis);
        $this->keys[] = 'iq_attempts';
        $this->reader = new Codec('none');
    }

    private function enabled($connection): bool
    {
        return config('id-queue.dashboard') === true
            && config("queue.connections.$connection.driver") === 'horizon-id';
    }

    private function legacyEvent($connection, ?JobPayload $payload): bool
    {
        return ! $payload instanceof DashboardPayload
            && config("queue.connections.$connection.migration", 'off') !== 'off';
    }

    private function frame($connection, JobPayload $payload): string
    {
        if ($payload instanceof DashboardPayload && $payload->frame() !== null) {
            return $payload->frame();
        }

        $options = config("queue.connections.$connection");

        return (new Codec($options['codec'] ?? 'zstd', $options['threshold'] ?? 1024))
            ->encode($payload->decoded);
    }

    private function timestamp(): string
    {
        return str_replace(',', '.', microtime(true));
    }

    private function expires(int $minutes): int
    {
        return CarbonImmutable::now()->addMinutes($minutes)->getTimestamp();
    }

    public function pushed($connection, $queue, JobPayload $payload)
    {
        if ($this->legacyEvent($connection, $payload) || ! $this->enabled($connection)) {
            return parent::pushed($connection, $queue, $payload);
        }

        $keys = [$payload->id(), 'recent_jobs', 'pending_jobs'];
        if ($payload instanceof DashboardPayload && $payload->rawDispatch) {
            array_push($keys, 'failed_jobs', 'recent_failed_jobs', 'completed_jobs', 'silenced_jobs', 'monitored_jobs');
        }

        Script::run($this->connection(), <<<'LUA'
if #KEYS > 3 then
    for i = 4, #KEYS do redis.call('zrem', KEYS[i], ARGV[1]) end
    redis.call('hdel', KEYS[1], 'status', 'failed_at', 'exception', 'context', 'completed_at', 'reserved_at', 'delay')
end
if ARGV[9] == '1' and redis.call('hexists', KEYS[1], 'status') == 1 then return 0 end
redis.call('zadd', KEYS[2], -ARGV[2], ARGV[1])
redis.call('zadd', KEYS[3], -ARGV[2], ARGV[1])
redis.call('hset', KEYS[1], 'id', ARGV[1], 'connection', ARGV[3], 'queue', ARGV[4],
    'name', ARGV[5], 'status', 'pending', 'payload', ARGV[6], 'iq_attempts', ARGV[7],
    'created_at', ARGV[2], 'updated_at', ARGV[2], 'iq_pushed', ARGV[10])
return redis.call('expireat', KEYS[1], ARGV[8])
LUA, count($keys), ...array_merge($keys, [$payload->id(), $this->timestamp(),
            $connection, $queue, $payload->displayName(), $this->frame($connection, $payload),
            $payload->decoded['attempts'] ?? 0, $this->expires($this->pendingJobExpires),
            config("queue.connections.$connection.dashboard_receipts") ? '1' : '0', $payload->decoded['pushedAt'] ?? '']));
    }

    /**
     * The ready list is visible before the migration event arrives. Never undo
     * a newer reservation or a terminal state, including during hash recovery.
     * Pass one attempt per key. Only missing or legacy rows need a second call.
     */
    private function transition($connection, $queue, array $jobs, $delay, bool $restore = false): void
    {
        $keys = [];
        $args = [$this->timestamp(), $delay === null ? '' : (string) $delay];
        foreach ($jobs as $payload) {
            $keys[] = $payload->id();
            $args[] = $payload->decoded['attempts'] ?? 0;
        }
        if ($restore) {
            $payload = $jobs[0];
            $keys[] = 'recent_jobs';
            $keys[] = 'pending_jobs';
            array_push($args, $payload->id(), $connection, $queue, $payload->displayName(),
                $this->frame($connection, $payload), $this->expires($this->pendingJobExpires));
        }

        $missing = Script::run($this->connection(), <<<'LUA'
local missing = {}
local restore = #ARGV ~= #KEYS + 2
for i = 1, restore and 1 or #KEYS do
    local key, attempt = KEYS[i], ARGV[i + 2]
    local status = redis.call('hget', key, 'status')
    local previous = tonumber(redis.call('hget', key, 'iq_attempts')) or -1
    if status ~= 'completed' and status ~= 'failed' and previous <= tonumber(attempt) then
        local complete = previous >= 0 and redis.call('hexists', key, 'payload') == 1
            and redis.call('hexists', key, 'id') == 1
        if not complete and restore then
            redis.call('zadd', KEYS[2], -ARGV[1], ARGV[4])
            redis.call('zadd', KEYS[3], -ARGV[1], ARGV[4])
            redis.call('hset', key, 'id', ARGV[4], 'connection', ARGV[5], 'queue', ARGV[6],
                'name', ARGV[7], 'payload', ARGV[8], 'created_at', ARGV[1])
        end
        if not complete and not restore then
            missing[#missing + 1] = i
        elseif ARGV[2] == '' then
            redis.call('hset', key, 'status', 'reserved', 'iq_attempts', attempt,
                'updated_at', ARGV[1], 'reserved_at', ARGV[1])
        else
            redis.call('hset', key, 'status', 'pending', 'iq_attempts', attempt,
                'updated_at', ARGV[1], 'delay', ARGV[2])
        end
        if not complete and restore then redis.call('expireat', key, ARGV[9]) end
    end
end
return missing
LUA, count($keys), ...$keys, ...$args);

        foreach ($missing as $index) {
            $this->transition($connection, $queue, [$jobs[$index - 1]], $delay, true);
        }
    }

    public function reserved($connection, $queue, JobPayload $payload)
    {
        if ($this->legacyEvent($connection, $payload) || ! $this->enabled($connection)) {
            return parent::reserved($connection, $queue, $payload);
        }

        $this->transition($connection, $queue, [$payload], null);
    }

    public function released($connection, $queue, JobPayload $payload, $delay = 0)
    {
        if ($this->legacyEvent($connection, $payload) || ! $this->enabled($connection)) {
            return parent::released($connection, $queue, $payload, $delay);
        }

        $this->transition($connection, $queue, [$payload], $delay);
    }

    public function migrated($connection, $queue, Collection $payloads)
    {
        if ($this->legacyEvent($connection, $payloads->first()) || ! $this->enabled($connection)) {
            return parent::migrated($connection, $queue, $payloads);
        }

        foreach ($payloads->chunk(100) as $chunk) {
            $this->transition($connection, $queue, $chunk->values()->all(), 0);
        }
    }

    public function completed(JobPayload $payload, $failed = false, $silenced = false)
    {
        if (! $payload instanceof DashboardPayload || ! $this->enabled($payload->connectionName)) {
            return parent::completed($payload, $failed, $silenced);
        }

        // Laravel emits JobDeleted during fail(), followed by JobFailed.
        if (! $failed && ! $this->finish($payload->connectionName, $payload->queueName, $payload,
            $silenced ? 'silenced_jobs' : 'completed_jobs', $this->completedJobExpires)) {
            return;
        }

        if ($payload->isRetry()) {
            $this->updateRetryInformationOnParent($payload, $failed);
        }
    }

    public function remember($connection, $queue, JobPayload $payload)
    {
        if ($this->legacyEvent($connection, $payload) || ! $this->enabled($connection)) {
            return parent::remember($connection, $queue, $payload);
        }

        $this->finish($connection, $queue, $payload, 'monitored_jobs', $this->monitoredJobExpires);
    }

    public function failed($exception, $connection, $queue, JobPayload $payload)
    {
        if ($this->legacyEvent($connection, $payload) || ! $this->enabled($connection)) {
            return parent::failed($exception, $connection, $queue, $payload);
        }

        $this->finish($connection, $queue, $payload, 'failed_jobs', $this->failedJobExpires, $exception);
    }

    /**
     * A handler may outlive the pending TTL. Rebuild the full record only when
     * needed and recheck the attempt in the same script as the index writes.
     */
    private function finish($connection, $queue, JobPayload $payload, string $index, int $ttl, $exception = null): bool
    {
        $keys = [$payload->id(), $index, 'pending_jobs'];
        $args = [$payload->id(), $this->timestamp(), $payload->decoded['attempts'] ?? 0,
            $this->expires($ttl), $index];
        if ($exception !== null) {
            array_push($keys, 'recent_failed_jobs', 'completed_jobs', 'silenced_jobs');
            array_push($args, (string) $exception, method_exists($exception, 'context')
                ? (string) json_encode($exception->context()) : '');
        }

        $args = array_pad($args, 7, '');
        $args[] = $payload->decoded['pushedAt'] ?? '';
        $script = <<<'LUA'
local pushed = redis.call('hget', KEYS[1], 'iq_pushed')
if pushed and pushed ~= '' and ARGV[8] ~= '' and pushed ~= ARGV[8] then return 0 end
local status = redis.call('hget', KEYS[1], 'status')
local previous = tonumber(redis.call('hget', KEYS[1], 'iq_attempts')) or -1
if previous > tonumber(ARGV[3]) or status == 'failed'
    or (status == 'completed' and ARGV[5] ~= 'monitored_jobs') then return 0 end
if previous < 0 or redis.call('hexists', KEYS[1], 'payload') == 0 or redis.call('hexists', KEYS[1], 'id') == 0 then
    if not ARGV[9] then return -1 end
    redis.call('hset', KEYS[1], 'id', ARGV[1], 'connection', ARGV[9], 'queue', ARGV[10],
        'name', ARGV[11], 'payload', ARGV[12], 'created_at', ARGV[2], 'iq_pushed', ARGV[8])
end
redis.call('zadd', KEYS[2], -ARGV[2], ARGV[1])
redis.call('zrem', KEYS[3], ARGV[1])
redis.call('hset', KEYS[1], 'iq_attempts', ARGV[3])
if ARGV[5] == 'failed_jobs' then
    redis.call('zadd', KEYS[4], -ARGV[2], ARGV[1])
    redis.call('zrem', KEYS[5], ARGV[1])
    redis.call('zrem', KEYS[6], ARGV[1])
    redis.call('hset', KEYS[1], 'status', 'failed', 'failed_at', ARGV[2],
        'exception', ARGV[6], 'context', ARGV[7])
elseif status ~= 'completed' then
    redis.call('hset', KEYS[1], 'status', 'completed', 'completed_at', ARGV[2])
end
redis.call('expireat', KEYS[1], ARGV[4])
return 1
LUA;
        $result = Script::run($this->connection(), $script, count($keys), ...$keys, ...$args);
        if ($result === -1) {
            array_push($args, $connection, $queue, $payload->displayName(), $this->frame($connection, $payload));
            $result = Script::run($this->connection(), $script, count($keys), ...$keys, ...$args);
        }

        return $result === 1;
    }

    public function reconcileRetry(JobPayload $payload, bool $failed): void
    {
        if ($payload->isRetry()) {
            $this->updateRetryInformationOnParent($payload, $failed);
        }
    }

    public function getJobs(array $ids, $indexFrom = 0)
    {
        return ClusterRecovery::run($this->connection(), fn () => parent::getJobs($ids, $indexFrom), true)
            ->each(fn ($job) => $this->expand($job));
    }

    public function findFailed($id)
    {
        $job = ClusterRecovery::run($this->connection(), fn () => parent::findFailed($id), true);

        return $job ? $this->expand($job) : null;
    }

    private function expand(object $job): object
    {
        if (is_string($job->payload) && str_starts_with($job->payload, 'IQ')) {
            $value = $this->reader->decode($job->payload);
            if (is_numeric($job->iq_attempts)) {
                $value['attempts'] = (int) $job->iq_attempts;
            }
            $job->payload = json_encode($value, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
        }

        unset($job->iq_attempts);

        return $job;
    }
}
