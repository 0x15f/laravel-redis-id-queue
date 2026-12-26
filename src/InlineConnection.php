<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Redis\Connections\Connection;
use Predis\Client;
use Predis\Connection\NodeConnectionInterface;
use Predis\Response\ServerException;
use Redis;
use WeakMap;

/** @internal Standalone queue and Horizon routing checks for combined writes. */
final class InlineConnection
{
    /** @var WeakMap<object, array{string, ?string, float}>|null */
    private static ?WeakMap $proofs = null;

    /**
     * A matching Laravel connection name alone does not prove co-location.
     * Set a random short-lived key through Horizon. Verify it through the
     * queue inside the same script, before modifying the queue or history.
     */
    private static function proof(Connection $dashboard, string $prefix): ?string
    {
        $client = $dashboard->client();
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

    /** @return array{string, string}|null */
    public static function shared(Connection $redis, Connection $dashboard): ?array
    {
        $prefix = PendingFrame::key($dashboard, '');
        if ($prefix === null || PendingFrame::key($redis, '') === null) {
            return null;
        }

        $queue = $redis->client();
        $history = $dashboard->client();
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

        $proof = self::proof($dashboard, $prefix);

        if ($proof === null) {
            return null;
        }

        return [$prefix, $proof];
    }

    public static function forget(Connection $dashboard): void
    {
        $client = $dashboard->client();
        if (isset(self::$proofs[$client])) {
            [$prefix, , $until] = self::$proofs[$client];
            self::$proofs[$client] = [$prefix, null, $until];
        }
    }
}
