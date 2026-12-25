<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Redis\Connections\Connection;
use InvalidArgumentException;
use RuntimeException;

/**
 * The ready list and sorted sets hold internal IDs only. The immutable job
 * body is written once. Every transition is a single atomic Redis command.
 * For Redis Cluster, include a queue-specific hash tag in the base key.
 */
final class Store
{
    public function __construct(private Connection $redis, private string $base)
    {
    }

    private function run(string $script, int $keys, mixed ...$args): mixed
    {
        return Script::run($this->redis, $script, $keys, ...$args);
    }

    /** A missing decoder is a worker fault. Return the intact job without counting an attempt. */
    public function defer(string $id, string $token, int $availableAt): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if redis.call('zrem', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('hincrby', KEYS[4], ARGV[1], -1)
redis.call('zadd', KEYS[3], ARGV[3], ARGV[1])
return 1
LUA, 4, $this->base.':leases', $this->base.':reserved', $this->base.':delayed',
            $this->base.':attempts', $id, $token, $availableAt);
    }


    public function push(string $id, string $body, int $attempts, ?int $availableAt): void
    {
        $added = $this->run(<<<'LUA'
if redis.call('hsetnx', KEYS[1], ARGV[1], ARGV[2]) == 0 then return 0 end
redis.call('hset', KEYS[2], ARGV[1], ARGV[3])
if ARGV[4] == '' then
    redis.call('rpush', KEYS[3], ARGV[1])
    redis.call('rpush', KEYS[4], 1)
else
    redis.call('zadd', KEYS[3], ARGV[4], ARGV[1])
end
return 1
LUA, 4, $this->base.':bodies', $this->base.':attempts',
            $availableAt === null ? $this->base : $this->base.':delayed', $this->base.':notify',
            $id, $body, $attempts, (string) $availableAt);

        if (! $added) {
            throw new RuntimeException('Unable to insert job with a unique queue ID.');
        }
    }

    /** @return array{string, string, int}|null ID, body and pre-reservation attempts. */
    public function reserve(string $token, int $deadline): ?array
    {
        $item = $this->run(<<<'LUA'
local id = redis.call('lindex', KEYS[1], 0)
if not id then return nil end
local body = redis.call('hget', KEYS[2], id)
if not body then return redis.error_reply('Missing queued body') end
local attempts = redis.call('hincrby', KEYS[3], id, 1)
redis.call('zadd', KEYS[4], ARGV[2], id)
redis.call('hset', KEYS[5], id, ARGV[1])
redis.call('lpop', KEYS[1])
if redis.call('llen', KEYS[6]) > redis.call('llen', KEYS[1]) then
    redis.call('lpop', KEYS[6])
end
return {id, body, attempts - 1}
LUA, 6, $this->base, $this->base.':bodies', $this->base.':attempts',
            $this->base.':reserved', $this->base.':leases', $this->base.':notify', $token, $deadline);

        return $item ? [$item[0], $item[1], (int) $item[2]] : null;
    }

    public function ack(string $id, string $token): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if redis.call('zrem', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('hdel', KEYS[3], ARGV[1])
redis.call('hdel', KEYS[4], ARGV[1])
return 1
LUA, 4, $this->base.':leases', $this->base.':reserved',
            $this->base.':bodies', $this->base.':attempts', $id, $token);
    }

    /** Isolate an unreadable body for manual recovery, outside queue clear(). */
    public function quarantine(string $id, string $token): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
local body = redis.call('hget', KEYS[3], ARGV[1])
if not body or not redis.call('zscore', KEYS[2], ARGV[1]) then return 0 end
redis.call('hset', KEYS[5], ARGV[1], body)
redis.call('zrem', KEYS[2], ARGV[1])
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('hdel', KEYS[3], ARGV[1])
redis.call('hdel', KEYS[4], ARGV[1])
return 1
LUA, 5, $this->base.':leases', $this->base.':reserved', $this->base.':bodies',
            $this->base.':attempts', $this->base.':quarantine', $id, $token);
    }

    public function release(string $id, string $token, int $availableAt): bool
    {
        return (bool) $this->run(<<<'LUA'
if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if redis.call('zrem', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('hdel', KEYS[1], ARGV[1])
redis.call('zadd', KEYS[3], ARGV[3], ARGV[1])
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

        return $this->run(<<<'LUA'
local moved = {}
for i = 1, 2 do
    local ids = redis.call('zrangebyscore', KEYS[i], '-inf', ARGV[1], 'limit', 0, ARGV[2])
    for _, id in ipairs(ids) do
        if ARGV[3] == '1' then
            moved[#moved + 1] = {redis.call('hget', KEYS[3], id), tonumber(redis.call('hget', KEYS[4], id))}
        end
        if i == 2 then redis.call('hdel', KEYS[5], id) end
        redis.call('zrem', KEYS[i], id)
        redis.call('rpush', KEYS[6], id)
        redis.call('rpush', KEYS[7], 1)
    end
end
return moved
LUA, 7, $this->base.':delayed', $this->base.':reserved', $this->base.':bodies',
            $this->base.':attempts', $this->base.':leases', $this->base, $this->base.':notify', $now, $limit, (int) $withBodies);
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
local count = redis.call('hlen', KEYS[4])
redis.call('del', unpack(KEYS))
return count
LUA, 7, $this->base, $this->base.':delayed', $this->base.':reserved',
            $this->base.':bodies', $this->base.':attempts', $this->base.':leases', $this->base.':notify');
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
    rows[#rows + 1] = {redis.call('hget', KEYS[2], id), tonumber(redis.call('hget', KEYS[3], id))}
end
return rows
LUA, 3, $key, $this->base.':bodies', $this->base.':attempts', $command);
    }

    public function oldest(): ?string
    {
        $body = $this->run(<<<'LUA'
local id = redis.call('lindex', KEYS[1], 0)
if id then return redis.call('hget', KEYS[2], id) end
LUA, 2, $this->base, $this->base.':bodies');

        return is_string($body) ? $body : null;
    }

    public function block(int $seconds): bool
    {
        return (bool) $this->redis->blpop([$this->base.':notify'], $seconds);
    }
}

