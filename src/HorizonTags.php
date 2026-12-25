<?php

namespace IdQueue;

use Laravel\Horizon\Repositories\RedisTagRepository;
use Predis\Response\ServerException;
use RuntimeException;

final class HorizonTags extends RedisTagRepository
{
    private const TARGETED_THRESHOLD = 256;

    // A query planning hint, never a cache of which tags are monitored.
    // A null hint keeps Horizon's normal reads after a permission denial.
    private ?bool $targeted = true;

    public function monitored(array $tags)
    {
        if ($tags === []) {
            return [];
        }

        if ($this->targeted && count($tags) <= 32) {
            $matches = $this->matchingIndexes($tags);
            if ($matches !== null) {
                $result = [];
                $keys = array_keys($tags);
                foreach ($matches as $index) {
                    $key = $keys[$index - 1];
                    $result[$key] = $tags[$key];
                }

                return $result;
            }
        }

        $monitored = $this->monitoring();
        if ($this->targeted !== null) {
            $this->targeted = count($monitored) >= self::TARGETED_THRESHOLD;
        }

        return array_intersect($tags, $monitored);
    }

    private function matchingIndexes(array $tags): ?array
    {
        // Keep large arguments and non-string comparisons on Horizon's path.
        foreach ($tags as $tag) {
            if (! is_string($tag) || strlen($tag) > 256) {
                return null;
            }
        }

        // SISMEMBER works before Redis 6.2 and across both cluster clients.
        // The script returns an empty list if it cannot read the set.
        try {
            $matches = Script::run($this->connection(), <<<'LUA'
local count = redis.pcall('scard', KEYS[1])
if type(count) ~= 'number' then return {} end
local result = {count}
if count > 0 then
    for i, tag in ipairs(ARGV) do
        local hit = redis.pcall('sismember', KEYS[1], tag)
        if type(hit) ~= 'number' then return {} end
        if hit == 1 then result[#result + 1] = i end
    end
end
return result
LUA, 1, 'monitoring', ...array_values($tags));
        } catch (RuntimeException|ServerException $error) {
            if (! str_starts_with($error->getMessage(), 'NOPERM ')) {
                throw $error;
            }

            // An ACL can allow SMEMBERS but forbid scripts on monitoring.
            $matches = [];
        }

        if ($matches === []) {
            $this->targeted = null;

            return null;
        }

        $this->targeted = array_shift($matches) >= self::TARGETED_THRESHOLD;

        return $matches;
    }
}
