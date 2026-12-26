<?php

namespace IdQueue;

use Carbon\CarbonImmutable;
use IdQueue\Compatibility\Framework;
use Illuminate\Contracts\Config\Repository as Config;
use Illuminate\Contracts\Redis\Factory;
use Illuminate\Redis\Connections\Connection;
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

    private function enabled($connection, ?Config $config = null): bool
    {
        $config ??= config();

        return $config->get('id-queue.dashboard') === true
            && $config->get("queue.connections.$connection.driver") === 'horizon-id';
    }

    private function legacyEvent($connection, ?JobPayload $payload): bool
    {
        return ! $payload instanceof DashboardPayload
            && config("queue.connections.$connection.migration", 'off') !== 'off';
    }

    private function frame($connection, JobPayload $payload): string
    {
        if ($this->legacyEvent($connection, $payload)) {
            return $payload->value;
        }

        if ($payload instanceof DashboardPayload && $payload->frame() !== null) {
            return $payload->frame();
        }

        $options = config("queue.connections.$connection");

        return Codec::forConnection($options)->encode($payload->decoded);
    }

    private function timestamp(): string
    {
        return str_replace(',', '.', microtime(true));
    }

    // Horizon 5.52 omits these two fields from its public job projections.
    // Preserve them for JSON writers and if a future reader asks for either.
    private function keepTimestamps($connection, JobPayload $payload, ?Config $config = null): bool
    {
        return ($config ?? config())->get('id-queue.dashboard_timestamps') !== false
            || $this->legacyEvent($connection, $payload)
            || in_array('created_at', $this->keys, true)
            || in_array('updated_at', $this->keys, true);
    }

    private function expires(int $minutes): int
    {
        // Horizon retention uses elapsed minutes. Keep Carbon's test clock
        // without constructing a date interval for every push and completion.
        return CarbonImmutable::now()->getTimestamp() + $minutes * 60;
    }

    // KEYS[1] already carries the ID. The byte length excludes any Redis
    // prefix. A custom key processor gets a literal marked with "=" instead.
    private static function idArgument(Connection $redis, string $id): int|string
    {
        return Script::standardKeys($redis) ? strlen($id) : '='.$id;
    }

    public function pushed($connection, $queue, JobPayload $payload)
    {
        // Resolve once per event. Long-running workers can switch tenants.
        $config = config();
        if (! $this->enabled($connection, $config)) {
            return parent::pushed($connection, $queue, $payload);
        }

        $keys = [$payload->id(), 'recent_jobs', 'pending_jobs'];
        // Laravel queue:retry reuses the UUID, including across a switch
        // back to JSON. Retire failure references for the previous dispatch.
        if (($payload instanceof DashboardPayload && $payload->rawDispatch) || $this->legacyEvent($connection, $payload)) {
            array_push($keys, 'failed_jobs', 'recent_failed_jobs', 'completed_jobs', 'silenced_jobs', 'monitored_jobs');
            foreach ($payload->tags() as $tag) {
                $keys[] = 'failed:'.$tag;
            }
        }

        $redis = $this->connection();
        // Keep both switches in the existing one-byte script argument.
        $flags = (int) (bool) $config->get("queue.connections.$connection.dashboard_receipts");
        if (! $this->keepTimestamps($connection, $payload, $config)) {
            $flags |= 2;
        }
        $script = <<<'LUA'
local length = tonumber(ARGV[1])
local id = length and string.sub(KEYS[1], #KEYS[1] - length + 1) or string.sub(ARGV[1], 2)
local flags = tonumber(ARGV[9]) -- bit 0: receipts, bit 1: omit raw timestamps
local status = redis.call('hexists', KEYS[1], 'status')
if status == 1 and #KEYS > 3 then
    for i = 4, #KEYS do redis.call('zrem', KEYS[i], id) end
    redis.call('hdel', KEYS[1], 'failed_at', 'exception', 'context', 'completed_at', 'reserved_at', 'delay')
elseif status == 1 and flags % 2 == 1 then
    return 0
end
local times
if flags >= 2 then
    times = {}
    -- A retry can reuse the UUID of a record written with timestamps.
    if status == 1 or #KEYS > 3 then redis.call('hdel', KEYS[1], 'created_at', 'updated_at') end
else
    times = {'created_at', ARGV[2], 'updated_at', ARGV[2]}
end
redis.call('zadd', KEYS[2], -ARGV[2], id)
redis.call('zadd', KEYS[3], -ARGV[2], id)
redis.call('hset', KEYS[1], 'id', id, 'connection', ARGV[3], 'queue', ARGV[4],
    'name', ARGV[5], 'status', 'pending', 'payload', ARGV[6], 'iq_attempts', ARGV[7],
    'iq_pushed', ARGV[10], unpack(times))
return redis.call('expireat', KEYS[1], ARGV[8])
LUA;
        $args = [self::idArgument($redis, $keys[0]), $this->timestamp(),
            $connection, $queue, $payload->displayName(), $this->frame($connection, $payload),
            $payload->decoded['attempts'] ?? 0, $this->expires($this->pendingJobExpires),
            $flags, $payload->decoded['pushedAt'] ?? ''];
        if ($payload instanceof DashboardPayload && InlinePush::stage($payload, $redis, $script, $keys, $args)) {
            return;
        }
        $stored = Script::runArgs($redis, $script, count($keys), array_merge($keys, $args));
        // Only standalone queues using Horizon's named Redis connection can
        // copy the pending frame. Bound the work performed inside Redis Lua.
        if ($stored && $payload instanceof DashboardPayload && $config->get('id-queue.reuse_pending') === true
            && $config->get("queue.connections.$connection.connection", 'default') === $config->get('horizon.use', 'default')
            && ($size = strlen($payload->frame() ?? '')) >= 512 && $size <= 1048576) {
            $payload->storedOn($redis);
        }
    }

    /**
     * The ready list is visible before the migration event arrives. Never undo
     * a newer reservation or a terminal state, including during hash recovery.
     * Check the dispatch timestamp as well as the attempt number. A retry
     * can reuse a UUID and reset attempts to zero. Only missing or legacy
     * rows need a second call.
     */
    private function transition($connection, $queue, array $jobs, $delay, bool $restore = false): void
    {
        $keys = [];
        $args = [$this->timestamp(), $delay === null ? '' : (string) $delay, (int) $restore];
        foreach ($jobs as $payload) {
            if ($delay === 0 && ! $restore && ($fields = MigrationPayload::fields($payload)) !== null) {
                $keys[] = $fields[0];
                array_push($args, $fields[1], $fields[2], '');
                continue;
            }
            $keys[] = $payload->id();
            $args[] = $payload->decoded['attempts'] ?? 0;
            $args[] = $payload->decoded['pushedAt'] ?? '';
            $args[] = ! $restore && $this->legacyEvent($connection, $payload) ? $payload->value : '';
        }
        if ($restore) {
            $payload = $jobs[0];
            $keys[] = 'recent_jobs';
            $keys[] = 'pending_jobs';
            array_push($args, $payload->id(), $connection, $queue, $payload->displayName(),
                $this->frame($connection, $payload), $this->expires($this->pendingJobExpires),
                (int) $this->keepTimestamps($connection, $payload));
        }

        $missing = Script::runArgs($this->connection(), <<<'LUA'
local missing = {}
local restore = ARGV[3] == '1'
for i = 1, restore and 1 or #KEYS do
    local key = KEYS[i]
    local attempt, pushed, json = ARGV[i * 3 + 1], ARGV[i * 3 + 2], ARGV[i * 3 + 3]
    local fields = redis.call('hmget', key, 'status', 'iq_attempts', 'iq_pushed', 'id', 'created_at', 'updated_at')
    local status, previous, active = fields[1], tonumber(fields[2]) or -1, fields[3]
    local same = not active or active == '' or pushed == '' or pushed == active
    if same and status ~= 'completed' and status ~= 'failed' and previous <= tonumber(attempt) then
        local complete = previous >= 0 and fields[4] and redis.call('hexists', key, 'payload') == 1
        -- Follow the producer's choice across rolling upgrades and mixed batches.
        -- An older worker can add updated_at on its own during a rollout.
        local timed = fields[5] or fields[6]
        if not complete and restore then
            timed = timed or ARGV[13] == '1'
            redis.call('zadd', KEYS[2], -ARGV[1], ARGV[7])
            redis.call('zadd', KEYS[3], -ARGV[1], ARGV[7])
            redis.call('hset', key, 'id', ARGV[7], 'connection', ARGV[8], 'queue', ARGV[9],
                'name', ARGV[10], 'payload', ARGV[11], 'iq_pushed', pushed,
                unpack(timed and {'created_at', ARGV[1]} or {}))
        end
        if not complete and not restore then
            missing[#missing + 1] = i
        else
            if json ~= '' and complete then redis.call('hset', key, 'payload', json) end
            if ARGV[2] == '' then
                if timed then
                    redis.call('hset', key, 'status', 'reserved', 'iq_attempts', attempt,
                        'updated_at', ARGV[1], 'reserved_at', ARGV[1])
                else
                    redis.call('hset', key, 'status', 'reserved', 'iq_attempts', attempt, 'reserved_at', ARGV[1])
                end
            else
                -- A migration usually retains both the pending status and counter.
                local update = timed and {'updated_at', ARGV[1]} or {}
                if fields[2] ~= attempt then
                    redis.call('hset', key, 'status', 'pending', 'iq_attempts', attempt, 'delay', ARGV[2], unpack(update))
                elseif status ~= 'pending' then
                    redis.call('hset', key, 'status', 'pending', 'delay', ARGV[2], unpack(update))
                else
                    redis.call('hset', key, 'delay', ARGV[2], unpack(update))
                end
            end
            if not complete then redis.call('expireat', key, ARGV[12]) end
        end
    end
end
return missing
LUA, count($keys), array_merge($keys, $args));

        foreach ($missing as $index) {
            $this->transition($connection, $queue, [$jobs[$index - 1]], $delay, true);
        }
    }

    public function reserved($connection, $queue, JobPayload $payload)
    {
        if (! $this->enabled($connection)) {
            return parent::reserved($connection, $queue, $payload);
        }

        $this->transition($connection, $queue, [$payload], null);
    }

    public function released($connection, $queue, JobPayload $payload, $delay = 0)
    {
        if (! $this->enabled($connection)) {
            return parent::released($connection, $queue, $payload, $delay);
        }

        $this->transition($connection, $queue, [$payload], $delay);
    }

    public function migrated($connection, $queue, Collection $payloads)
    {
        if (! $this->enabled($connection)) {
            return parent::migrated($connection, $queue, $payloads);
        }

        foreach ($payloads->chunk(100) as $chunk) {
            $this->transition($connection, $queue, $chunk->values()->all(), 0);
        }
    }

    /**
     * Horizon omits the connection from its completion callback. During a
     * rolling migration a late JSON completion may refer to a UUID already
     * reused by queue:retry. Resolve only the routing fields, then compare
     * the dispatch timestamp atomically in finish().
     */
    private function legacyLocation(JobPayload $payload): array
    {
        if (config('id-queue.dashboard') === true) {
            foreach (config('queue.connections', []) as $options) {
                if (($options['driver'] ?? null) === 'horizon-id' && ($options['migration'] ?? 'off') !== 'off') {
                    return array_values($this->connection()->hmget($payload->id(), ['connection', 'queue']));
                }
            }
        }

        return [null, null];
    }

    public function completed(JobPayload $payload, $failed = false, $silenced = false)
    {
        [$connection, $queue] = $payload instanceof DashboardPayload
            ? [$payload->connectionName, $payload->queueName]
            : $this->legacyLocation($payload);

        if (! $connection || ! $this->enabled($connection)) {
            return parent::completed($payload, $failed, $silenced);
        }

        // Laravel emits JobDeleted during fail(), followed by JobFailed.
        if ($failed || ! $this->finish($connection, $queue, $payload,
            $silenced ? 'silenced_jobs' : 'completed_jobs', $this->completedJobExpires)) {
            return;
        }

        if ($payload->isRetry()) {
            $this->updateRetryInformationOnParent($payload, $failed);
        }
    }

    /**
     * @internal Return false before writing if the normal listener must handle it.
     * Only bounded string tags have the same membership rules in PHP and Redis.
     *
     * @param  array{string, string, string}|null  $metrics  Queue key, job key and elapsed milliseconds.
     */
    public function completeWithTags(DashboardPayload $payload, HorizonTags $repository, ?array $metrics = null,
        ?InlineAck $ack = null): bool
    {
        $connection = $payload->connectionName;
        if (! $connection || ! $this->enabled($connection)) {
            return false;
        }

        $tags = $payload->tags();
        $index = $payload->isSilenced() ? 'silenced_jobs' : 'completed_jobs';
        if ($tags === [] && $metrics === null && $ack === null) {
            $this->finish($connection, $payload->queueName, $payload, $index, $this->completedJobExpires);

            return true;
        }

        if (! is_array($tags) || ! HorizonTags::canCheckInRedis($tags)
            || $this->completedJobExpires <= 0 || $this->monitoredJobExpires <= 0) {
            return false;
        }

        $lookup = $tags === [] ? null : ($repository->tryEmptySet() ? [] : $tags);
        try {
            return $this->finish($connection, $payload->queueName, $payload, $index, $this->completedJobExpires,
                tags: $lookup, metrics: $metrics, ack: $ack);
        } catch (\RuntimeException|\Predis\Response\ServerException $error) {
            // A Redis ACL selector can allow separate operations but reject
            // EVAL's expanded key list before running any Lua. Never retry
            // script failures or an ambiguous transport error.
            $message = $error->getMessage();
            if (str_starts_with($message, 'NOPERM ') && str_contains($message, 'permissions to access')
                && ! str_contains($message, 'user_script')) {
                return false;
            }

            throw $error;
        }
    }

    public function remember($connection, $queue, JobPayload $payload)
    {
        if (! $this->enabled($connection)) {
            return parent::remember($connection, $queue, $payload);
        }

        $this->finish($connection, $queue, $payload, 'monitored_jobs', $this->monitoredJobExpires);
    }

    public function failed($exception, $connection, $queue, JobPayload $payload)
    {
        if (! $this->enabled($connection)) {
            return parent::failed($exception, $connection, $queue, $payload);
        }

        if ($this->finish($connection, $queue, $payload, 'failed_jobs', $this->failedJobExpires, $exception)) {
            $this->reconcileRetry($payload, true);
        }
    }

    /**
     * A handler may outlive the pending TTL. Rebuild the full record only when
     * needed and recheck the attempt in the same script as the index writes.
     */
    private function finish($connection, $queue, JobPayload $payload, string $index, int $ttl, $exception = null,
        ?array $tags = null, ?array $metrics = null, ?InlineAck $ack = null): bool
    {
        $keys = [$payload->id(), $index, 'pending_jobs'];
        // Pass the dispatch marker on every completion. Only failures need
        // exception fields. The full index name already travels as a Redis key.
        $redis = $this->connection();
        $args = [self::idArgument($redis, $keys[0]), $this->timestamp(), $payload->decoded['attempts'] ?? 0,
            $this->expires($ttl), (int) ($index === 'monitored_jobs'), $payload->decoded['pushedAt'] ?? ''];
        if ($exception !== null) {
            array_push($keys, 'recent_failed_jobs', 'completed_jobs', 'silenced_jobs');
            array_push($args, (string) $exception, method_exists($exception, 'context')
                ? (string) json_encode($exception->context()) : '');
        } elseif ($tags !== null) {
            $keys[] = 'monitoring';
            if ($tags !== []) {
                $keys[] = 'monitored_jobs';
                $args[] = $args[3] + ($this->monitoredJobExpires - $ttl) * 60;
                foreach ($tags as $tag) {
                    $args[] = $tag;
                }
            }
        }

        $script = <<<'LUA'
local length = tonumber(ARGV[1])
local id = length and string.sub(KEYS[1], #KEYS[1] - length + 1) or string.sub(ARGV[1], 2)
local fields = redis.call('hmget', KEYS[1], 'status', 'iq_attempts', 'iq_pushed', 'id')
local status, previous, pushed = fields[1], tonumber(fields[2]) or -1, fields[3]
if pushed and pushed ~= '' and ARGV[6] ~= '' and pushed ~= ARGV[6] then return 0 end
if previous > tonumber(ARGV[3]) or status == 'failed'
    or (status == 'completed' and ARGV[5] ~= '1' and previous >= 0) then return 0 end
local failed = #KEYS == 6
local combined = #KEYS == 4 or #KEYS == 5
if previous < 0 or not fields[4] or redis.call('hexists', KEYS[1], 'payload') == 0 then
    -- Let the regular listener rebuild an expired record with the full frame.
    if combined then return 0 end
    local offset = failed and 9 or 7
    if not ARGV[offset] then return -1 end
    redis.call('hset', KEYS[1], 'id', id, 'connection', ARGV[offset], 'queue', ARGV[offset+1],
        'name', ARGV[offset+2], 'payload', ARGV[offset+3], 'iq_pushed', ARGV[6],
        unpack(ARGV[offset+4] == '1' and {'created_at', ARGV[2]} or {}))
end
local monitored = false
if #KEYS == 4 then
    -- A previous lookup found no monitored tags. Recheck atomically.
    if redis.pcall('scard', KEYS[4]) ~= 0 then return 0 end
elseif #KEYS == 5 then
    for i = 8, #ARGV do
        local hit = redis.pcall('sismember', KEYS[4], ARGV[i])
        if type(hit) ~= 'number' then return 0 end
        if hit == 1 then
            monitored = true
            break
        end
    end
end
redis.call('zadd', KEYS[2], -ARGV[2], id)
redis.call('zrem', KEYS[3], id)
if failed then
    redis.call('zadd', KEYS[4], -ARGV[2], id)
    redis.call('zrem', KEYS[5], id)
    redis.call('zrem', KEYS[6], id)
    redis.call('hset', KEYS[1], 'status', 'failed', 'failed_at', ARGV[2],
        'exception', ARGV[7], 'context', ARGV[8], 'iq_attempts', ARGV[3])
elseif status ~= 'completed' and fields[2] == ARGV[3] then
    -- Reservation already stored this attempt. Avoid replicating it again.
    redis.call('hset', KEYS[1], 'status', 'completed', 'completed_at', ARGV[2])
elseif status ~= 'completed' then
    redis.call('hset', KEYS[1], 'status', 'completed', 'completed_at', ARGV[2], 'iq_attempts', ARGV[3])
elseif fields[2] ~= ARGV[3] then
    redis.call('hset', KEYS[1], 'iq_attempts', ARGV[3])
end
if monitored then
    local added = redis.pcall('zadd', KEYS[5], -ARGV[2], id)
    if type(added) ~= 'number' then
        redis.call('expireat', KEYS[1], ARGV[4])
        return redis.error_reply('ERR monitored_jobs: ' .. added.err)
    end
end
redis.call('expireat', KEYS[1], monitored and ARGV[7] or ARGV[4])
return 1
LUA;
        if ($metrics !== null) {
            // Keep all keys explicit for Cluster. Only a successful completion
            // may increment metrics. A missing record (-1) needs the normal
            // listener to restore the payload and sample the timer separately.
            static $combined;
            $combined ??= "local function finish(KEYS, ARGV)\n".$script."\nend\n".<<<'LUA'
local n = #KEYS - 4
local result = finish({unpack(KEYS, 1, n)}, {unpack(ARGV, 1, #ARGV - 1)})
-- Only a missing record needs translating. Preserve error replies after writes.
if result == -1 then return 0 end
if result ~= 1 then return result end
local KEYS = {unpack(KEYS, n + 1)}
local ARGV = {ARGV[#ARGV]}
LUA
                ."\n".HorizonMetrics::UPDATE;
            $script = $combined;
            array_push($keys, $metrics[0], 'measured_queues', $metrics[1], 'measured_jobs');
            $args[] = $metrics[2];
        }
        if ($ack !== null) {
            return $ack->stage($redis, $script, $keys, $args);
        }
        $result = Script::runArgs($redis, $script, count($keys), array_merge($keys, $args));
        if ($result === -1) {
            array_push($args, $connection, $queue, $payload->displayName(), $this->frame($connection, $payload),
                (int) $this->keepTimestamps($connection, $payload));
            $result = Script::runArgs($redis, $script, count($keys), array_merge($keys, $args));
        }

        return $result === 1;
    }

    /**
     * Horizon dispatches the retry before linking it to its parent. By the
     * time this runs the child may already have finished on another worker.
     * Append and update in Redis so concurrent retries cannot lose each other.
     */
    public function storeRetryReference($id, $retryId)
    {
        Script::run($this->connection(), <<<'LUA'
if redis.call('hexists', KEYS[1], 'id') == 0 then return 0 end
local list = cjson.decode(redis.call('hget', KEYS[1], 'retried_by') or '[]')
local status = redis.call('hget', KEYS[2], 'status')
if status ~= 'completed' and status ~= 'failed' then status = 'pending' end
for _, item in ipairs(list) do
    if item.id == ARGV[1] then return 0 end
end
list[#list + 1] = {id = ARGV[1], status = status, retried_at = tonumber(ARGV[2])}
redis.call('hset', KEYS[1], 'retried_by', cjson.encode(list))
return 1
LUA, 2, (string) $id, (string) $retryId, (string) $retryId, CarbonImmutable::now()->getTimestamp());
    }

    protected function updateRetryInformationOnParent(JobPayload $payload, $failed)
    {
        Script::run($this->connection(), <<<'LUA'
local history = redis.call('hget', KEYS[1], 'retried_by')
if not history then return 0 end
local pushed = redis.call('hget', KEYS[2], 'iq_pushed')
if pushed and pushed ~= '' and ARGV[3] ~= '' and pushed ~= ARGV[3] then return 0 end
local list = cjson.decode(history)
for _, item in ipairs(list) do
    if item.id == ARGV[1] and item.status ~= ARGV[2] then
        item.status = ARGV[2]
        redis.call('hset', KEYS[1], 'retried_by', cjson.encode(list))
        return 1
    end
end
return 0
LUA, 2, $payload->retryOf(), $payload->id(), $payload->id(), $failed ? 'failed' : 'completed',
            $payload->decoded['pushedAt'] ?? '');
    }

    public function reconcileRetry(JobPayload $payload, bool $failed): void
    {
        if ($payload->isRetry()) {
            $this->updateRetryInformationOnParent($payload, $failed);
        }
    }

    public function getJobs(array $ids, $indexFrom = 0)
    {
        if (! $ids) {
            return new Collection;
        }

        $rows = ClusterRecovery::run($this->connection(), function () use ($ids) {
            // The job detail endpoint only needs one HMGET. Keep the
            // cluster-specific pipeline and its failover handling intact.
            if (count($ids) === 1 && ! Framework::isCluster($this->connection())) {
                return [$this->connection()->hmget(reset($ids), $this->keys)];
            }

            return $this->pipeline(function ($pipe) use ($ids) {
                foreach ($ids as $id) {
                    $pipe->hmget($id, $this->keys);
                }
            });
        }, true);

        // PhpRedis keys its pipeline replies by field, Predis by position.
        // Keep Horizon's order and skip expired records without materializing
        // filtered, reindexed and mapped copies of the whole page.
        $jobs = [];
        for ($i = 0, $count = count($rows); $i < $count; $i++) {
            $row = $rows[$i];
            unset($rows[$i]);
            if (! is_array($row) || ($row['id'] ?? $row[0] ?? false) === false) {
                continue;
            }
            $job = (object) (isset($row['id']) ? $row : array_combine($this->keys, $row));
            unset($row);
            $job->index = $indexFrom++;
            $jobs[] = $this->expand($job);
        }

        return new Collection($jobs);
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
            // The API returns JSON. Release the binary frame before
            // allocating its potentially much larger JSON representation.
            $job->payload = null;
            if (is_numeric($job->iq_attempts)) {
                $value['attempts'] = (int) $job->iq_attempts;
            }
            $job->payload = EventJson::encode($value);
        }

        unset($job->iq_attempts);

        return $job;
    }
}
