<?php

declare(strict_types=1);

use IdQueue\Store;
use Illuminate\Redis\Connections\Connection;

/** Shared by the isolated single-node and native cluster tests. */
function checkMigrationChunks(Connection $redis): void
{
    $assert = static function (bool $ok, string $why): void {
        if (! $ok) {
            throw new RuntimeException($why);
        }
    };
    $base = Store::key('batch-'.bin2hex(random_bytes(8)));
    $default = new Store($redis, $base);
    $polling = new Store($redis, $base, notify: false);
    try {
        foreach ([[true, true], [true, false], [false, true], [false, false]] as [$notify, $withBodies]) {
            $store = $notify ? $default : $polling;
            $expected = $history = [];
            // More than two chunks from each source, with ties at the limit.
            foreach (['expired', 'delayed'] as $kind) {
                for ($i = 206; $i >= 0; $i--) {
                    $id = sprintf('%s-%03d', $kind, $i);
                    $now = $i === 206 ? 11 : 10;
                    $store->push($id, "body\0$id", 0, $kind === 'delayed' ? $now : null);
                    if ($kind === 'expired') {
                        $assert($store->reserve("token-$id", $now)[0] === $id, 'Wrong original owner');
                    }
                }
            }
            $store->push('ahead', 'first', 0, null);
            $redis->hdel("$base:bodies", 'delayed-099');
            foreach (['delayed', 'expired'] as $kind) {
                for ($i = 0; $i < 205; $i++) {
                    $id = sprintf('%s-%03d', $kind, $i);
                    $expected[] = $id;
                    if ($withBodies && $id !== 'delayed-099') {
                        $history[] = ["body\0$id", (int) ($kind === 'expired')];
                    }
                }
            }
            $assert($store->migrate(10, 205, $withBodies) === $history, 'Wrong attempts or migration events');
            $assert($store->counts() === [411, 2, 2], 'Limit or future score ignored');
            $assert($redis->lrange($base, 0, -1) === ['ahead', ...$expected], 'Chunk crossed the FIFO boundary');
            $assert((int) $redis->llen("$base:notify") === ($notify ? 411 : 0), 'Wrong chunk wake-up count');
            $assert((int) $redis->hlen("$base:leases") === 2, 'Leaked or prematurely removed leases');
            $assert(! $store->ack('expired-100', 'token-expired-100'), 'Old worker acknowledged a moved job');
            $assert($store->migrate(10, 205, false) === [] && $store->counts() === [413, 1, 1], 'Wrong second move');
            $assert((int) $redis->llen("$base:notify") === ($notify ? 413 : 0), 'Wrong single-item wake-up count');
            $assert($store->ack('expired-206', 'token-expired-206'), 'Future lease invalidated');

            for ($i = 0; $i < 100; $i++) {
                $item = $store->reserve('live', 50);
                $assert($item[0] === ($i === 0 ? 'ahead' : $expected[$i - 1]) && $store->ack($item[0], 'live'),
                    'Could not acknowledge a moved job');
            }
            try {
                $store->reserve('missing', 50);
                throw new RuntimeException('Missing job skipped quarantine');
            } catch (UnexpectedValueException) {
                $assert((bool) $redis->hexists("$base:quarantine", 'delayed-099'), 'Missing quarantine');
            }
            $redis->del("$base:quarantine");
            $assert($store->reserve('live', 50)[0] === 'delayed-100', 'Missing body displaced the next job');
            $assert($store->clear() === 313, 'Unexpected cleanup count');
            $assert(! $redis->exists("$base:notify"), 'Clear left wake-up tokens');
        }
    } finally {
        $default->clear();
        $redis->del("$base:quarantine");
    }
    echo "PASS migration order, attempts, missing bodies, notifications and leases across chunks\n";
}
