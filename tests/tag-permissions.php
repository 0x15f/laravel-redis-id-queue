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
