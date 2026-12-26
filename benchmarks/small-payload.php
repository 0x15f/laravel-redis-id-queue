<?php

declare(strict_types=1);

use IdQueue\IdQueue;
use IdQueue\PendingPayload;
use Illuminate\Container\Container;
use Illuminate\Contracts\Encryption\Encrypter as Cipher;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Encryption\Encrypter;
use Illuminate\Redis\RedisManager;

// Isolate preparation after Laravel has already serialized and encoded a job.
// Both paths run against the same input. Only sub-4096-byte jobs changed.
$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

class SmallPayload
{
    public function __construct(public string $field) {}
}

class SecretPayload extends SmallPayload implements ShouldBeEncrypted {}

function micros(): int
{
    $r = getrusage();

    return ($r['ru_utime.tv_sec'] + $r['ru_stime.tv_sec']) * 1000000 + $r['ru_utime.tv_usec'] + $r['ru_stime.tv_usec'];
}

$app = new Container;
$app->instance(Cipher::class, new Encrypter(random_bytes(32), 'AES-256-CBC'));
$q = new IdQueue(new RedisManager($app, 'phpredis', []));
$q->setContainer($app);
$create = (new ReflectionMethod($q, 'createPayloadArray'))->getClosure($q);
$eligible = (new ReflectionMethod($q, 'canReusePayload'))->getClosure();
$fields = ['type' => 'job', 'tags' => ['shop:42'], 'silenced' => false, 'pushedAt' => '1700000000.1234'];
$iterations = 2500;

echo "field_bytes,json_bytes,kind,repeat,method,iterations,php_us,peak_B\n";
foreach ([0, 256, 1024] as $size) {
    foreach (['plain', 'encrypted', 'unicode', 'nested'] as $kind) {
        $field = $kind === 'unicode' ? str_repeat('é', intdiv($size, 2)) : str_repeat('x', $size);
        $job = $kind === 'encrypted' ? new SecretPayload($field) : new SmallPayload($field);
        $array = $create($job, 'idq:{default}') + ['delay' => null];
        if ($kind === 'nested') {
            $array['context'] = ['value' => 1.0];
        }
        $json = json_encode($array, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
        $decoded = array_merge(json_decode($json, true, flags: JSON_THROW_ON_ERROR), $fields);
        $expected = json_encode($decoded, JSON_THROW_ON_ERROR);
        if (strlen($json) >= 4096 || $eligible($array) !== ($kind !== 'nested')) {
            throw new RuntimeException('Unexpected input');
        }

        $prepare = static function (bool $reuse) use ($json, $array, $fields, $eligible) {
            if ($reuse && $eligible($array)) {
                $pending = new PendingPayload('{}');
                $pending->decoded = $array;

                return $pending->set($fields)->materialize($json);
            }

            return (new PendingPayload($json))->set($fields)->materialize();
        };

        for ($repeat = 0; $repeat <= 8; $repeat++) {
            foreach ($repeat % 2 ? [true, false] : [false, true] as $reuse) {
                $test = $prepare($reuse);
                if ($test->decoded !== $decoded || $test->value !== $expected) {
                    throw new RuntimeException('Changed Horizon JSON');
                }
                unset($test);
                memory_reset_peak_usage();
                $base = memory_get_usage();
                $start = micros();
                for ($i = 0; $i < $iterations; $i++) {
                    $prepare($reuse);
                }
                $elapsed = micros() - $start;
                $peak = memory_get_peak_usage() - $base;
                if ($repeat > 0) {
                    printf("%d,%d,%s,%d,%s,%d,%.4f,%d\n", $size, strlen($json), $kind, $repeat,
                        $reuse ? 'reuse' : 'decode', $iterations, $elapsed / $iterations, $peak);
                }
            }
        }
    }
}
