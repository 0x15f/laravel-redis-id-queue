<?php

declare(strict_types=1);

namespace IdQueue;

use IdQueue\Compatibility\Framework;
use Illuminate\Redis\Connections\Connection;
use InvalidArgumentException;
use LengthException;
use LogicException;
use RuntimeException;
use UnexpectedValueException;

/**
 * The ready list and sorted sets hold internal IDs only. The immutable job
 * body is written once. Every transition is a single atomic Redis command.
 * For Redis Cluster, include a queue-specific hash tag in the base key.
 */
final class Store
{
    public function __construct(
        private Connection $redis,
        private string $base,
        private bool $mirrorBodies = false,
        private bool $sparseAttempts = false,
        private bool $notify = true,
    ) {
    }

    /** @internal Build the Redis key from a queue name already resolved by Laravel. */
    public static function key(string $name): string
    {
        return 'idq:{'.rawurlencode($name).'}';
    }

    private function run(string $script, int $keys, mixed ...$args): mixed
    {
        return Script::runArgs($this->redis, $script, $keys, $args);
    }

    /** A missing decoder is a worker fault. Return the intact job without counting an attempt. */
    public function defer(string $id, string $token, int $availableAt): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if not redis.call('zscore', KEYS[2], ARGV[1]) then return 0 end
-- Lua errors do not roll back prior writes. Check the destination before
-- changing attempts, then remove the lease only after the job is delayed.
redis.call('zscore', KEYS[3], ARGV[1])
redis.call('hincrby', KEYS[4], ARGV[1], -1)
redis.call('zadd', KEYS[3], ARGV[3], ARGV[1])
redis.call('zrem', KEYS[2], ARGV[1])
redis.call('hdel', KEYS[1], ARGV[1])
return 1
LUA, 4, $this->base.':leases', $this->base.':reserved', $this->base.':delayed',
            $this->base.':attempts', $id, $token, $availableAt);
    }

    private const PUSH = <<<'LUA'
local body = ARGV[2]
local flags = tonumber(ARGV[5]) -- bit 0: mirror, bit 1: omit wake-up
if KEYS[6] then
    -- A listener may have removed or replaced the pending record. The
    -- response -1 is reserved for a miss BEFORE any mutation in this script.
    body = redis.pcall('hget', KEYS[6], 'payload')
    if type(body) ~= 'string' or #body ~= tonumber(ARGV[6]) or redis.sha1hex(body) ~= ARGV[2] then
        return -1
    end
end
-- Check index types before writing the body. A rejected push can be retried.
if ARGV[4] == '' then
    redis.call('llen', KEYS[3])
    redis.call('llen', KEYS[4])
else
    redis.call('zcard', KEYS[3])
end
if redis.call('hexists', KEYS[2], ARGV[1]) == 1 or redis.call('hexists', KEYS[5], ARGV[1]) == 1 then return 0 end
if redis.call('hsetnx', KEYS[1], ARGV[1], body) == 0 then return 0 end
if flags % 2 == 1 then redis.call('hset', KEYS[5], ARGV[1], body) end
-- HINCRBY creates a missing counter on first reservation. Keep the
-- HEXISTS collision and type check above even when omitting a zero.
if ARGV[3] ~= '' then redis.call('hset', KEYS[2], ARGV[1], ARGV[3]) end
if ARGV[4] == '' then
    redis.call('rpush', KEYS[3], ARGV[1])
    if flags < 2 then redis.call('rpush', KEYS[4], 1) end
else
    redis.call('zadd', KEYS[3], ARGV[4], ARGV[1])
end
return 1
LUA;

    public function push(string $id, string $body, int $attempts, ?int $availableAt,
        ?string $source = null, ?InlinePush $inline = null): void
    {
        $keys = [$this->base.':bodies', $this->base.':attempts',
            $availableAt === null ? $this->base : $this->base.':delayed', $this->base.':notify',
            $this->base.':mirror'];
        $initial = $this->sparseAttempts && $attempts === 0 ? '' : $attempts;
        $flags = (int) $this->mirrorBodies | ($this->notify ? 0 : 2);
        $added = -1;
        if ($inline !== null) {
            $added = $inline->insert($this->redis, self::PUSH, $keys, $id, $body, $initial, $flags, $availableAt);
        } elseif ($source !== null) {
            $added = PendingFrame::push($this->redis, self::PUSH, $keys, $source, [
                $id, sha1($body), $initial, (string) $availableAt, $flags, strlen($body),
            ]);
        }
        if ($added === -1) {
            array_push($keys, $id, $body, $initial, (string) $availableAt, $flags);
            $added = Script::runArgs($this->redis, self::PUSH, 5, $keys);
        }

        if (! $added) {
            throw new RuntimeException('Unable to insert job with a unique queue ID.');
        }
    }

    // A nil Lua result means nothing was due. An empty table means jobs
    // moved without payloads. A plain worker can still reserve immediately.
    private const MIGRATE = <<<'LUA'
local function migrate(delayed, now, limit, mode)
    -- Idle and immediate polls need no migration tables or destination checks.
    local scheduled = redis.call('zrangebyscore', delayed, '-inf', now, 'limit', 0, limit)
    local expired = redis.call('zrangebyscore', KEYS[4], '-inf', now, 'limit', 0, limit)
    if #scheduled == 0 and #expired == 0 then return nil end
    local ready, bodies, attempts, reserved, leases, notify, mirror = unpack(KEYS, 1, 7)
    local sources, due = {delayed, reserved}, {scheduled, expired}
    local withBodies = mode % 4 == 1
    local moved, signals = {}, mode < 4 and {}
    -- Preflight both destinations before moving the first item in either batch.
    local ahead = redis.call('llen', ready)
    redis.call('llen', notify)
    if #due[2] > 0 then redis.call('hlen', leases) end
    local counted
    if withBodies then
        redis.call('hlen', bodies)
        counted = redis.call('hlen', attempts) > 0
        redis.call('hlen', mirror)
    end
    -- Each source gets its own budget, so a delayed backlog cannot starve
    -- expired leases. Let one oversized job through per source to ensure progress.
    for i = 1, 2 do
        local ids = due[i]
        local count = #ids
        if withBodies then
            local bytes = 0
            for index, id in ipairs(ids) do
                local body = redis.call('hget', bodies, id) or redis.call('hget', mirror, id)
                if body then
                    local size = #body
                    if size >= 12 and string.sub(body, 1, 2) == 'IQ' then
                        -- The frame stores its uncompressed length as a big-endian uint32.
                        local a, b, c, d = string.byte(body, 5, 8)
                        size = math.max(size, ((a * 256 + b) * 256 + c) * 256 + d)
                    end
                    if bytes > 0 and bytes + size > 2097152 then
                        count = index - 1
                        break
                    end
                    bytes = bytes + size
                    moved[#moved + 1] = {body, counted and tonumber(redis.call('hget', attempts, id)) or 0}
                end
            end
        end
        -- Preserve order, including missing bodies that must reach quarantine.
        -- Bound unpack even when the configured batch exceeds Lua's stack.
        if count == 1 then
            redis.call('rpush', ready, ids[1])
            redis.call('zrem', sources[i], ids[1])
            if i == 2 then redis.call('hdel', leases, ids[1]) end
            if signals then redis.call('rpush', notify, 1) end
        elseif count > 1 then
            if signals then
                for j = #signals + 1, math.min(count, 100) do signals[j] = 1 end
            end
            for start = 1, count, 100 do
                local last = math.min(start + 99, count)
                redis.call('rpush', ready, unpack(ids, start, last))
                -- ZRANGEBYSCORE began at -inf with offset zero. Nothing
                -- can interleave, so each chunk is still the first N members.
                -- Replicate a range instead of a second list of IDs. Keep
                -- ZREM for installations without the range command.
                local removed = redis.pcall('zremrangebyrank', sources[i], 0, last - start)
                if type(removed) ~= 'number' then
                    redis.call('zrem', sources[i], unpack(ids, start, last))
                end
                if i == 2 then redis.call('hdel', leases, unpack(ids, start, last)) end
                if signals then redis.call('rpush', notify, unpack(signals, 1, last - start + 1)) end
            end
        end
    end
    return moved, ahead == 0
end
LUA;

    private const TAKE = <<<'LUA'
local id = redis.call('lindex', KEYS[1], 0)
-- Distinguish a completely idle poll from a future job or live lease.
if not id then return empty and 0 or nil end
-- Even polling workers must consume any older producer's wake-ups.
local notified = empty and quiet and 0 or redis.call('llen', KEYS[6])
if not KEYS[9] then redis.call('zcard', KEYS[4]) end
if not empty then redis.call('hlen', KEYS[5]) end
local body = redis.call('hget', KEYS[2], id)
-- HINCRBY validates attempts before the first write on the common path.
-- Mirror repair or quarantine can write earlier and still need preflight.
if not body or ARGV[3] == '1' then redis.call('hlen', KEYS[3]) end
if not body then
    body = redis.call('hget', KEYS[7], id)
    if body then redis.call('hset', KEYS[2], id, body) end
elseif ARGV[3] == '1' then
    redis.call('hsetnx', KEYS[7], id, body)
end
local result
if body then
    -- A migration listener may have reserved the first job, replaced its
    -- body or changed the order. Redis always chooses the ID and attempts.
    local hint = KEYS[9] and 7 or 4
    if ARGV[hint] and #body == tonumber(ARGV[hint]) and redis.sha1hex(body) == ARGV[hint+1] then
        body = 0
    end
    local attempts = redis.call('hincrby', KEYS[3], id, 1)
    redis.call('zadd', KEYS[4], ARGV[2], id)
    redis.call('hset', KEYS[5], id, ARGV[1])
    result = {id, body, attempts - 1}
else
    -- A missing body must not block every subsequent job.
    redis.call('hset', KEYS[8], id, '')
    redis.call('hdel', KEYS[3], id)
    result = {id}
end
redis.call('lpop', KEYS[1])
if notified > 0 and notified > redis.call('llen', KEYS[1]) then
    redis.call('lpop', KEYS[6])
end
return result
LUA;

    private const RESERVE = "local empty, quiet = false, false\n".self::TAKE;

    private const POLL = self::MIGRATE."\n".<<<'LUA'
local mode = tonumber(ARGV[6])
local quiet = mode >= 4
-- Only a definite zero proves these keys are absent throughout this script.
-- Existing metadata, wrong types or an ACL denial take the full path.
local empty
if quiet then
    empty = redis.pcall('exists', KEYS[9], KEYS[4], KEYS[5], KEYS[6]) == 0
else
    empty = redis.pcall('exists', KEYS[9], KEYS[4], KEYS[5]) == 0
end
if not empty then
    local moved, first = migrate(KEYS[9], ARGV[4], ARGV[5], mode)
    if moved and mode % 4 ~= 2 then return {first and 1 or 0, moved} end
end
LUA
        ."\n".self::TAKE;

    /** @internal Never skip a reservation based on an earlier observation. */
    public function stillIdle(): bool
    {
        if (! Script::standardKeys($this->redis)) {
            return false;
        }

        $client = $this->redis->client();
        try {
            if (Framework::isCluster($this->redis)) {
                // Route to the primary even when the client balances reads
                // across replicas. Keep Cluster recovery on the script path.
                return Script::run($this->redis, "return redis.call('exists', KEYS[1], KEYS[2], KEYS[3])",
                    3, $this->base, $this->base.':delayed', $this->base.':reserved') === 0;
            }
            if ($client instanceof \Predis\Client && (
                $client->getConnection()::class !== \Predis\Connection\StreamConnection::class
                || $client->getCommandFactory()->getCommandClass('EXISTS') !== \Predis\Command\Redis\EXISTS::class
            )) {
                return false;
            }

            // A false/error response must never be mistaken for integer zero.
            return $client->exists($this->base, $this->base.':delayed', $this->base.':reserved') === 0;
        } catch (RuntimeException|\Predis\Response\ServerException|\RedisClusterException $e) {
            if (str_starts_with($e->getMessage(), 'NOPERM ')) {
                return false;
            }

            throw $e;
        }
    }

    /**
     * A migration must reach Horizon before this worker reserves a job.
     * Plain workers can reserve in the same call even after moving due jobs.
     *
     * @return array{string, string, int}|array{migrated: list<array{string, int}>, first?: string}|null
     */
    public function poll(string $token, int $deadline, int $now, int $limit, bool $withBodies,
        bool $optimizeMigration = false, ?string $migrated = null, ?bool &$idle = null): ?array
    {
        if ($limit < 1) {
            throw new InvalidArgumentException('Migration batch size must be positive.');
        }

        // 0 reports the migration alone, 1 includes Horizon bodies,
        // 2 continues straight to the reservation. Bit 2 suppresses wake-ups.
        $mode = ($withBodies ? 1 : ($optimizeMigration ? 2 : 0)) | ($this->notify ? 0 : 4);
        $hint = $migrated !== null && self::canReuse($migrated) ? [strlen($migrated), sha1($migrated)] : [];
        $item = $this->run(self::POLL, 9, $this->base, $this->base.':bodies', $this->base.':attempts',
            $this->base.':reserved', $this->base.':leases', $this->base.':notify',
            $this->base.':mirror', $this->base.':quarantine', $this->base.':delayed',
            $token, $deadline, (int) $this->mirrorBodies, $now, $limit, $mode, ...$hint);

        $idle = $item === 0;
        if ($idle) {
            return null;
        }

        // IDs are bulk strings, even for a numeric ID. A migration
        // returns an integer flag indicating whether the ready list was empty.
        if (! is_int($item[0] ?? null)) {
            if (($item[1] ?? null) === 0 && $hint) {
                $item[1] = $migrated;
            }

            return $this->reservation($item);
        }

        $result = ['migrated' => $item[1]];
        if ($optimizeMigration && $item[0] === 1 && isset($item[1][0][0]) && self::canReuse($item[1][0][0])) {
            $result['first'] = $item[1][0][0];
        }

        return $result;
    }

    private static function canReuse(string $body): bool
    {
        $size = strlen($body);

        return $size >= 256 && $size <= 1048576;
    }

    /** @return array{string, string, int}|null ID, body and pre-reservation attempts. */
    public function reserve(string $token, int $deadline, ?string $migrated = null): ?array
    {
        // Skip the second download only for bounded, already received
        // frames. Compare inside the script, before trusting the hint.
        $hint = $migrated !== null && self::canReuse($migrated) ? [strlen($migrated), sha1($migrated)] : [];

        $item = $this->run(self::RESERVE, 8, $this->base, $this->base.':bodies', $this->base.':attempts',
            $this->base.':reserved', $this->base.':leases', $this->base.':notify',
            $this->base.':mirror', $this->base.':quarantine', $token, $deadline, (int) $this->mirrorBodies, ...$hint);
        if (($item[1] ?? null) === 0 && $hint) {
            $item[1] = $migrated;
        }

        return $this->reservation($item);
    }

    private function reservation(array|false|null $item): ?array
    {
        if ($item && count($item) === 1) {
            throw new UnexpectedValueException("Missing queue body for {$item[0]}. ID moved to quarantine.");
        }

        return $item ? [$item[0], $item[1], (int) $item[2]] : null;
    }

    /** Fall back only for invalid frames. A missing extension still defers the job. */
    public function decode(Codec $codec, string $id, string $token, string $body): array
    {
        try {
            return $codec->decode($body);
        } catch (UnexpectedValueException|LengthException $error) {
            $backup = $this->redis->hget($this->base.':mirror', $id);
            if (! is_string($backup) || $backup === $body) {
                throw $error;
            }

            $payload = $codec->decode($backup);
            $restored = $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('hset', KEYS[2], ARGV[1], ARGV[3])
return 1
LUA, 2, $this->base.':leases', $this->base.':bodies', $id, $token, $backup);
            if (! $restored) {
                throw new RuntimeException('Reservation changed during queue body repair.');
            }

            return $payload;
        }
    }

    public function ack(string $id, string $token, ?string $receipt = null, int $due = 0, ?InlineAck $inline = null): bool
    {
        $keys = [
            $this->base.':leases', $this->base.':reserved', $this->base.':bodies',
            $this->base.':attempts', $this->base.':mirror',
        ];
        $args = [$id, $token];
        if ($receipt !== null && $receipt !== '') {
            $keys[] = $this->base.':receipts';
            $keys[] = $this->base.':receipt-due';
            $args[] = $receipt;
            $args[] = $due;
        }

        $script = <<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('hlen', KEYS[3])
redis.call('hlen', KEYS[4])
-- Producers and consumers may disagree about mirroring during rollout.
-- Reuse the type check to skip work only when the hash is empty.
local mirrored = redis.call('hlen', KEYS[5]) > 0
if ARGV[3] then
    if not redis.call('zscore', KEYS[2], ARGV[1]) then return 0 end
    redis.call('zcard', KEYS[7])
    local body = redis.call('hget', KEYS[3], ARGV[1]) or (mirrored and redis.call('hget', KEYS[5], ARGV[1]))
    if not body then return -1 end
    redis.call('hset', KEYS[6], ARGV[1], ARGV[3] .. body)
    redis.call('zadd', KEYS[7], ARGV[4], ARGV[1])
end
if redis.call('zrem', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('hdel', KEYS[3], ARGV[1])
redis.call('hdel', KEYS[4], ARGV[1])
if mirrored then redis.call('hdel', KEYS[5], ARGV[1]) end
return 1
LUA;
        if ($inline !== null && $receipt === null) {
            $accepted = $inline->run($this->redis, $script, $keys, $args);
            if ($accepted !== null) {
                return $accepted;
            }
        }
        $result = Script::runArgs($this->redis, $script, count($keys), array_merge($keys, $args));

        if ($result === -1) {
            throw new RuntimeException("Missing queue body for {$id}. Cannot save a completion receipt.");
        }

        return (bool) $result;
    }

    /** Isolate an unreadable body for manual recovery, outside queue clear(). */
    public function quarantine(string $id, string $token): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
local body = redis.call('hget', KEYS[3], ARGV[1])
if not body or not redis.call('zscore', KEYS[2], ARGV[1]) then return 0 end
redis.call('hlen', KEYS[4])
redis.call('hlen', KEYS[6])
redis.call('hset', KEYS[5], ARGV[1], body)
redis.call('zrem', KEYS[2], ARGV[1])
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('hdel', KEYS[3], ARGV[1])
redis.call('hdel', KEYS[4], ARGV[1])
redis.call('hdel', KEYS[6], ARGV[1])
return 1
LUA, 6, $this->base.':leases', $this->base.':reserved', $this->base.':bodies',
            $this->base.':attempts', $this->base.':quarantine', $this->base.':mirror', $id, $token);
    }

    public function release(string $id, string $token, int $availableAt): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if not redis.call('zscore', KEYS[2], ARGV[1]) then return 0 end
redis.call('zadd', KEYS[3], ARGV[3], ARGV[1])
redis.call('zrem', KEYS[2], ARGV[1])
redis.call('hdel', KEYS[1], ARGV[1])
return 1
LUA, 3, $this->base.':leases', $this->base.':reserved', $this->base.':delayed',
            $id, $token, $availableAt);
    }

    /**
     * Move up to $limit jobs per sorted set, invalidating expired leases.
     *
     * @return list<array{string, int}>
     */
    public function migrate(int $now, int $limit, bool $withBodies = true): array
    {
        if ($limit < 1) {
            throw new InvalidArgumentException('Migration batch size must be positive.');
        }

        $script = self::MIGRATE."\nreturn migrate(KEYS[8], ARGV[1], ARGV[2], tonumber(ARGV[3])) or {}";
        $mode = (int) $withBodies | ($this->notify ? 0 : 4);

        return $this->run($script, 8, $this->base, $this->base.':bodies', $this->base.':attempts',
            $this->base.':reserved', $this->base.':leases', $this->base.':notify',
            $this->base.':mirror', $this->base.':delayed', $now, $limit, $mode);
    }

    /** @return array{int, int, int} Pending, delayed and reserved. */
    public function counts(): array
    {
        return $this->run(<<<'LUA'
return {redis.call('llen', KEYS[1]), redis.call('zcard', KEYS[2]), redis.call('zcard', KEYS[3])}
LUA, 3, $this->base, $this->base.':delayed', $this->base.':reserved');
    }

    public function clear(): int
    {
        return $this->run(<<<'LUA'
local count = redis.call('llen', KEYS[1]) + redis.call('zcard', KEYS[2]) + redis.call('zcard', KEYS[3])
redis.call('del', unpack(KEYS))
return count
LUA, 8, $this->base, $this->base.':delayed', $this->base.':reserved',
            $this->base.':bodies', $this->base.':attempts', $this->base.':leases', $this->base.':notify', $this->base.':mirror');
    }

    /** @return list<array{string, int}> */
    public function inspect(string $state): array
    {
        [$key, $command] = match ($state) {
            'pending' => [$this->base, 'lrange'],
            'delayed', 'reserved' => [$this->base.':'.$state, 'zrange'],
            default => throw new InvalidArgumentException('Unknown queue state.'),
        };

        return $this->run(<<<'LUA'
local rows = {}
for _, id in ipairs(redis.call(ARGV[1], KEYS[1], 0, -1)) do
    local body = redis.call('hget', KEYS[2], id) or redis.call('hget', KEYS[4], id)
    rows[#rows + 1] = {body or '', tonumber(redis.call('hget', KEYS[3], id)) or 0}
end
return rows
LUA, 4, $key, $this->base.':bodies', $this->base.':attempts', $this->base.':mirror', $command);
    }

    public function oldest(): ?string
    {
        $body = $this->run(<<<'LUA'
local id = redis.call('lindex', KEYS[1], 0)
if id then return redis.call('hget', KEYS[2], id) or redis.call('hget', KEYS[3], id) end
LUA, 3, $this->base, $this->base.':bodies', $this->base.':mirror');

        return is_string($body) ? $body : null;
    }

    public function block(int $seconds): bool
    {
        if (! $this->notify) {
            throw new LogicException('Cannot block on an ID queue with notifications disabled.');
        }

        return (bool) $this->redis->blpop([$this->base.':notify'], $seconds);
    }
}

