<?php

declare(strict_types=1);

use IdQueue\HorizonTags;
use Illuminate\Redis\RedisManager;

use function Orchestra\Testbench\container;

// Run only on the disposable container created by scripts/pressure.sh.
$client = getenv('REDIS_CLIENT');
if (! isset($argv[1]) || ! is_file($argv[1].'/vendor/autoload.php') || ! chdir($argv[1])
    || getenv('REDIS_PORT') !== '16845' || ! in_array($client, ['phpredis', 'predis'], true)) {
    throw new RuntimeException('Run scripts/pressure.sh');
}
$loader = require 'vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
$app = container()->createApplication();
set_exception_handler(static function (Throwable $error): never {
    fwrite(STDERR, $error.PHP_EOL);
    exit(1);
});
$admin = new Redis;
$admin->connect('127.0.0.1', 16845, 2);
if (! getenv('IDQ_TEST_NODE') || $admin->info('server')['run_id'] !== getenv('IDQ_TEST_NODE')) {
    throw new RuntimeException('Unexpected Redis instance');
}

foreach ([
    'selector' => ['+smembers', '(+eval +evalsha ~other:*)'],
    'cold script' => ['+smembers', '+evalsha'],
    'denied SCARD' => ['+smembers', '+eval', '+evalsha', '+sismember'],
    'denied SISMEMBER' => ['+smembers', '+eval', '+evalsha', '+scard'],
    'targeted only' => ['+eval', '+evalsha', '+scard', '+sismember'],
] as $case => $rules) {
    $admin->rawCommand('SCRIPT', 'FLUSH', 'SYNC');
    $admin->sadd('acl:monitoring', 'yes', ...range(1, 512));
    $user = 'tags-'.bin2hex(random_bytes(8));
    $password = bin2hex(random_bytes(32));
    if (! $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password,
        '+ping', '+select', '+client', '~acl:monitoring', ...$rules)) {
        throw new RuntimeException($admin->getLastError());
    }

    try {
        $manager = new RedisManager($app, $client, ['options' => ['prefix' => 'acl:'], 'horizon' => [
            'host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password,
        ]]);
        $repo = new HorizonTags($manager);
        $tags = ['yes', 'no', 'yes'];
        if ($repo->monitored($tags) !== [0 => 'yes', 2 => 'yes']) {
            throw new RuntimeException("Unexpected matching tags for $case");
        }
        $admin->srem('acl:monitoring', 'yes');
        if ($repo->monitored($tags) !== []) {
            throw new RuntimeException("Stale tags after removal for $case");
        }
    } finally {
        $admin->rawCommand('ACL', 'DELUSER', $user);
        $admin->del('acl:monitoring');
    }
}
echo "PASS $client tag permissions and fallback\n";

// A selector can permit dashboard scripts and separate SMEMBERS reads,
// while denying EVAL access to the monitoring set in the same command.
config(['id-queue.dashboard' => true, 'queue.connections.probe.driver' => 'horizon-id',
    'horizon.trim.monitored' => 60, 'horizon.trim.completed' => 60]);
foreach (['separate', 'no-membership', 'equal-retention', 'changed', 'wrong-type', 'inline-wrong-type'] as $case) {
    $user = 'completion-'.bin2hex(random_bytes(8));
    $password = bin2hex(random_bytes(32));
    $rules = $case === 'separate'
        ? ['(+smembers ~finish:monitoring)', '(+eval +evalsha +hmget +hexists +hset +zadd +zrem +expireat ~finish:id ~finish:*_jobs)']
        : ['~finish:*', '+eval', '+evalsha', '+smembers', '+scard', '+hmget', '+hexists', '+hset', '+zadd', '+zrem', '+expireat'];
    if (in_array($case, ['equal-retention', 'changed', 'wrong-type', 'inline-wrong-type'], true)) {
        $rules[] = '+sismember';
    }
    if ($case === 'inline-wrong-type') {
        array_push($rules, '+sadd', '+hmset');
    }
    if (! $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password,
        '+ping', '+select', '+client', ...$rules)) {
        throw new RuntimeException($admin->getLastError());
    }
    try {
        $manager = new RedisManager($app, $client, ['options' => ['prefix' => 'finish:'], 'horizon' => [
            'host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password,
        ]]);
        $repo = new HorizonTags($manager);
        config(['horizon.trim.monitored' => str_ends_with($case, 'wrong-type') ? 5 : 60]);
        $jobs = new \IdQueue\DashboardRepository($manager);
        $payload = new \IdQueue\DashboardPayload(new \Laravel\Horizon\JobPayload(
            '{"id":"id","attempts":1,"tags":["yes"]}'
        ), 'probe', 'orders');
        if ($case === 'changed') {
            $repo->monitored(['yes']);
        }
        $admin->sadd('finish:monitoring', $case === 'equal-retention' ? 'no' : 'yes');
        if ($case !== 'changed') {
            $repo->monitored(['yes']);
        }
        $admin->hmset('finish:id', ['id' => 'id', 'payload' => '{}', 'status' => 'reserved', 'iq_attempts' => 1]);
        if (str_ends_with($case, 'wrong-type')) {
            $admin->set('finish:monitored_jobs', 'unrelated');
            try {
                $jobs->completeWithTags($payload, $repo,
                    $case === 'inline-wrong-type' ? ['queue:orders', 'job:probe', '1'] : null);
                throw new RuntimeException('Monitored index error was lost');
            } catch (Throwable $error) {
                if (! str_contains($error->getMessage(), 'WRONGTYPE')) {
                    throw $error;
                }
            }
            if ($admin->get('finish:monitored_jobs') !== 'unrelated'
                || $admin->exists('finish:queue:orders') || $admin->exists('finish:job:probe')
                || $admin->hget('finish:id', 'status') !== 'completed'
                || ! is_numeric($admin->zscore('finish:completed_jobs', 'id'))
                || abs($admin->ttl('finish:id') - 3600) > 10) {
                throw new RuntimeException('Failed monitored write changed completion or retention');
            }
            continue;
        }
        $combined = $jobs->completeWithTags($payload, $repo);
        if ($combined !== ($case === 'equal-retention')) {
            throw new RuntimeException("Unexpected completion path for $case");
        }
        if (! $combined) {
            if ($admin->hget('finish:id', 'status') !== 'reserved' || $admin->exists('finish:completed_jobs')) {
                throw new RuntimeException("Completion wrote before falling back for $case");
            }
            $jobs->completed($payload);
            if ($repo->monitored($payload->tags())) {
                $jobs->remember('probe', 'orders', $payload);
            }
        }
        if ($admin->hget('finish:id', 'status') !== 'completed'
            || ! is_numeric($admin->zscore('finish:completed_jobs', 'id'))
            || is_numeric($admin->zscore('finish:monitored_jobs', 'id')) !== ($case !== 'equal-retention')) {
            throw new RuntimeException("Unexpected completion indexes for $case");
        }
    } finally {
        $admin->rawCommand('ACL', 'DELUSER', $user);
        $admin->del('finish:monitoring', 'finish:id', 'finish:completed_jobs', 'finish:monitored_jobs');
    }
}
echo "PASS $client completion permissions, equal retention and monitoring changes\n";

// A single selector must cover all script keys. Separate permissions for
// history and counters must still permit the ordinary two calls.
foreach (['split', 'wrong-type'] as $case) {
    $user = 'metrics-'.bin2hex(random_bytes(8));
    $password = bin2hex(random_bytes(32));
    $rules = $case === 'split'
        ? ['(+eval +evalsha +hmget +hexists +hset +zadd +zrem +expireat ~m:id ~m:*_jobs)',
            '(+eval +evalsha +hmget +hmset +sadd ~m:queue:* ~m:job:* ~m:measured_*)']
        : ['~m:*', '+eval', '+evalsha', '+hmget', '+hexists', '+hset', '+zadd', '+zrem', '+expireat', '+hmset', '+sadd'];
    if (! $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password,
        '+ping', '+select', '+client', ...$rules)) {
        throw new RuntimeException($admin->getLastError());
    }
    try {
        $manager = new RedisManager($app, $client, ['options' => ['prefix' => 'm:'], 'horizon' => [
            'host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password,
        ]]);
        $jobs = new \IdQueue\DashboardRepository($manager);
        $payload = new \IdQueue\DashboardPayload(new \Laravel\Horizon\JobPayload(
            '{"id":"id","attempts":1,"tags":[]}'
        ), 'probe', 'orders');
        $admin->hmset('m:id', ['id' => 'id', 'payload' => '{}', 'status' => 'reserved', 'iq_attempts' => 1]);
        $sample = ['queue:orders', 'job:Job', '123.45'];
        if ($case === 'split') {
            if ($jobs->completeWithTags($payload, new HorizonTags($manager), $sample)
                || $admin->hget('m:id', 'status') !== 'reserved' || $admin->exists('m:queue:orders')) {
                throw new RuntimeException('Combined write ran despite split ACL selectors');
            }
            $jobs->completed($payload);
            \IdQueue\Script::run($manager->connection('horizon'), \IdQueue\HorizonMetrics::UPDATE, 4,
                $sample[0], 'measured_queues', $sample[1], 'measured_jobs', $sample[2]);
            if ($admin->hget('m:job:Job', 'throughput') !== '1') {
                throw new RuntimeException('Fallback lost job metrics');
            }
        } else {
            // Redis cannot roll back the first counter. Never replay after a partial write.
            $admin->set('m:job:Job', 'invalid');
            try {
                $jobs->completeWithTags($payload, new HorizonTags($manager), $sample);
                throw new RuntimeException('Failed job metric did not surface');
            } catch (Throwable $error) {
                if (! str_contains($error->getMessage(), 'WRONGTYPE')) {
                    throw $error;
                }
            }
        }
        if ($admin->hget('m:id', 'status') !== 'completed' || $admin->ttl('m:id') <= 0
            || $admin->hget('m:queue:orders', 'throughput') !== '1') {
            throw new RuntimeException("Missing completion or duplicate counter on $case");
        }
    } finally {
        $admin->rawCommand('ACL', 'DELUSER', $user);
        $admin->del('m:id', 'm:completed_jobs', 'm:queue:orders', 'm:job:Job', 'm:measured_jobs', 'm:measured_queues');
    }
}
echo "PASS $client metric ACL fallback and partial-write handling\n";


// A deployment may grant ZREM but not the range variant. Verify the script
// moves only the selected prefix and still wakes one consumer per moved job.
$user = 'batch-'.bin2hex(random_bytes(8));
$password = bin2hex(random_bytes(32));
if (! $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password,
    '+ping', '+select', '+client', '+eval', '+evalsha', '+zrangebyscore',
    '+llen', '+rpush', '+zrem', '~batch:*')) {
    throw new RuntimeException($admin->getLastError());
}
try {
    $manager = new RedisManager($app, $client, ['options' => ['prefix' => 'batch:'], 'default' => [
        'host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password,
    ]]);
    $store = new \IdQueue\Store($manager->connection(), 'work');
    $admin->zadd('batch:work:delayed', 1, 'first', 2, 'second', 3, 'future');
    $store->migrate(2, 100, false);
    if ($admin->lrange('batch:work', 0, -1) !== ['first', 'second']
        || $admin->zrange('batch:work:delayed', 0, -1) !== ['future']
        || $admin->llen('batch:work:notify') !== 2) {
        throw new RuntimeException('Range command permission fallback failed');
    }
    // This user also lacks EXISTS. A denied shortcut must not skip a due job.
    $polling = new \IdQueue\Store($manager->connection(), 'work', notify: false);
    if ($polling->stillIdle()) {
        throw new RuntimeException('An ACL error was treated as proof of an empty queue');
    }
    if ($polling->poll('unused', 20, 3, 10, false) !== ['migrated' => []]
        || $admin->lrange('batch:work', 0, -1) !== ['first', 'second', 'future']
        || $admin->llen('batch:work:notify') !== 2) {
        throw new RuntimeException('Polling fallback without EXISTS changed migration or wake-ups');
    }
} finally {
    $admin->rawCommand('ACL', 'DELUSER', $user);
    $admin->del('batch:work', 'batch:work:delayed', 'batch:work:notify');
}
echo "PASS $client migration with ZREM only\n";

// The enqueue script can see a denied tag read after inserting the job, or
// Redis can reject its extended key list before the first write.
final class TaggedAclJob
{
    public function tags(): array
    {
        return ['watched', 'ignored'];
    }
}

config(['id-queue.mode' => 'off', 'id-queue.inline_push' => true, 'horizon.use' => 'default']);
$app->register(\IdQueue\ServiceProvider::class);
foreach (['no-scard', 'split-keys', 'no-sismember'] as $case) {
    $user = 'push-'.bin2hex(random_bytes(8));
    $prefix = $user.':';
    $password = bin2hex(random_bytes(32));
    $rules = match ($case) {
        'no-scard' => ["~{$prefix}*", '+smembers'],
        'no-sismember' => ["~{$prefix}*", '+smembers', '+scard', '+sismember'],
        'split-keys' => ["~{$prefix}idq:*", "~{$prefix}*_jobs", "~{$prefix}????????-????-????-????-????????????",
            "~{$prefix}watched", "(+smembers ~{$prefix}monitoring)"],
    };
    if (! $admin->rawCommand('ACL', 'SETUSER', $user, 'reset', 'on', '>'.$password,
        '+ping', '+select', '+client', '+eval', '+evalsha', '+set', '+exists', '+hexists', '+hset',
        '+hsetnx', '+llen', '+rpush', '+zadd', '+expireat', ...$rules)) {
        throw new RuntimeException($admin->getLastError());
    }
    try {
        $server = ['host' => '127.0.0.1', 'port' => 16845, 'username' => $user, 'password' => $password];
        $manager = new RedisManager($app, $client, [
            'options' => ['prefix' => $prefix], 'default' => $server, 'horizon' => $server,
        ]);
        $app->instance('redis', $manager);
        $app->forgetInstance(\Laravel\Horizon\Contracts\JobRepository::class);
        $app->forgetInstance(\Laravel\Horizon\Contracts\TagRepository::class);
        config(["queue.connections.$user" => [
            'driver' => 'horizon-id', 'queue' => 'orders', 'connection' => 'default', 'codec' => 'none',
        ]]);
        $admin->sadd($prefix.'monitoring', 'watched');
        $queue = app('queue')->connection($user);
        $id = $queue->push(new TaggedAclJob);
        $key = $prefix.$queue->getQueue(null);
        $member = $admin->lindex($key, 0);
        if (count($admin->keys($prefix.'idq:inline:*')) !== 1
            || ! is_string($member) || $admin->llen($key) !== 1 || $admin->llen($key.':notify') !== 1
            || $admin->hlen($key.':bodies') !== 1 || $admin->hget($prefix.$id, 'status') !== 'pending'
            || $admin->hget($key.':bodies', $member) !== $admin->hget($prefix.$id, 'payload')
            || $admin->zrange($prefix.'watched', 0, -1) !== [$id] || $admin->exists($prefix.'ignored')) {
            throw new RuntimeException("Missing or duplicate inline push or tag on $case");
        }
        if ($case === 'no-sismember') {
            // The first push warmed both the producer and the repository.
            // A one-member set keeps the ordinary fallback on SMEMBERS.
            $counts = static function () use ($admin): array {
                preg_match_all('/^cmdstat_(scard|sismember|smembers|zadd):calls=(\d+),/m',
                    $admin->rawCommand('INFO', 'commandstats'), $matches);

                return array_combine($matches[1], array_map('intval', $matches[2]))
                    + ['scard' => 0, 'sismember' => 0, 'smembers' => 0, 'zadd' => 0];
            };
            if (! $admin->rawCommand('ACL', 'SETUSER', $user, '-sismember')) {
                throw new RuntimeException($admin->getLastError());
            }
            for ($i = 0; $i <= 18; $i++) {
                $before = $counts();
                $id = $queue->push(new TaggedAclJob);
                $after = $counts();
                if ($i === 0) {
                    $log = $admin->rawCommand('ACL', 'LOG', 1)[0] ?? [];
                    if (! in_array($user, $log, true) || ! in_array('lua', $log, true)
                        || ! in_array('sismember', $log, true)) {
                        throw new RuntimeException('No SISMEMBER denial inside the enqueue script');
                    }
                    if (! $admin->rawCommand('ACL', 'SETUSER', $user, '+sismember')) {
                        throw new RuntimeException($admin->getLastError());
                    }
                }
                // After 16 ordinary pushes, probe the set again, then check both tags inline.
                if ($after['scard'] - $before['scard'] !== (int) ($i === 0 || $i >= 17)
                    || $after['smembers'] - $before['smembers'] !== (int) ($i < 18)
                    || $after['sismember'] - $before['sismember'] !== ($i === 18 ? 2 : 0)) {
                    throw new RuntimeException("Wrong monitoring reads after SISMEMBER denial at push $i");
                }
                // Two history indexes and exactly one monitored tag, even on fallback.
                if ($after['zadd'] - $before['zadd'] !== 3 || ! is_numeric($admin->zscore($prefix.'watched', $id))
                    || $admin->exists($prefix.'ignored') || $admin->llen($key) !== $i + 2
                    || $admin->llen($key.':notify') !== $i + 2 || $admin->hlen($key.':bodies') !== $i + 2
                    || $admin->hget($prefix.$id, 'status') !== 'pending') {
                    throw new RuntimeException("Missing or duplicate publication after SISMEMBER denial at push $i");
                }
            }
        }
    } finally {
        $admin->rawCommand('ACL', 'DELUSER', $user);
        if ($keys = $admin->keys($prefix.'*')) {
            $admin->del(...$keys);
        }
    }
}
echo "PASS $client inline push tag permissions and single publication\n";
