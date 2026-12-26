<?php

declare(strict_types=1);

use IdQueue\IdQueue;
use Illuminate\Container\Container;
use Illuminate\Contracts\Encryption\Encrypter as Cipher;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Encryption\Encrypter;
use Illuminate\Foundation\Queue\Queueable;
use Illuminate\Queue\Attributes\Timeout;
use Illuminate\Queue\Attributes\Tries;
use Illuminate\Redis\RedisManager;

// Isolate Laravel payload construction, including serialization and UUID creation.
// No Redis command, Horizon listener, outer JSON or queue codec runs here.
$loader = require $argv[1].'/vendor/autoload.php';
$source = realpath($argv[2].'/src');
$loader->addPsr4('IdQueue\\', $source.'/');
if (dirname((new ReflectionClass(IdQueue::class))->getFileName()) !== $source) {
    throw new RuntimeException('Loaded the wrong package');
}

class Invoice implements ShouldQueue
{
    public function __construct(public string $field) {}
}

class BatchInvoice extends Invoice
{
    use Queueable;
}

class EncryptedInvoice extends BatchInvoice implements ShouldBeEncrypted {}

class TimedInvoice extends BatchInvoice
{
    public int $tries = 5;
    public int $timeout = 60;
}

#[Tries(4)]
#[Timeout(12)]
class AnnotatedInvoice extends BatchInvoice {}

class DynamicInvoice extends Invoice
{
    public function __isset(string $name): bool
    {
        return $name === 'tries';
    }

    public function __get(string $name): int
    {
        return 7;
    }
}

function cpuMicros(): int
{
    $usage = getrusage();

    return ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec']) * 1_000_000
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

$container = new Container;
$cipher = new Encrypter(random_bytes(32), 'AES-256-CBC');
$container->instance(Cipher::class, $cipher);
$queue = new IdQueue(new RedisManager($container, 'phpredis', []));
$queue->setContainer($container);
$create = (new ReflectionMethod($queue, 'createPayloadArray'))->getClosure($queue);

$cases = [
    Invoice::class => [null, null],
    BatchInvoice::class => [null, null],
    EncryptedInvoice::class => [null, null],
    TimedInvoice::class => [5, 60],
    AnnotatedInvoice::class => [4, 12],
    DynamicInvoice::class => [7, null],
];
if ($argv[3] === 'reverse') {
    $cases = array_reverse($cases, true);
}
foreach ($cases as $class => [$tries, $timeout]) {
    $job = new $class(str_repeat('x', 256));
    $verify = static function (array $payload) use ($job, $cipher, $tries, $timeout) {
        $command = $payload['data']['command'];
        if ($job instanceof ShouldBeEncrypted) {
            $command = $cipher->decrypt($command);
        }
        if ($payload['maxTries'] !== $tries || $payload['timeout'] !== $timeout
            || $payload['id'] !== $payload['uuid'] || $payload['attempts'] !== 0
            || $command !== serialize($job) || $payload['data']['commandName'] !== $job::class) {
            throw new RuntimeException('Unexpected Laravel payload for '.$job::class);
        }
    };
    for ($i = 0; $i < 40; $i++) {
        $verify($create($job, 'idq:{default}'));
    }

    $iterations = 3000;
    memory_reset_peak_usage();
    $base = memory_get_usage();
    $cpu = cpuMicros();
    $start = hrtime(true);
    for ($i = 0; $i < $iterations; $i++) {
        $create($job, 'idq:{default}');
    }
    $elapsed = hrtime(true) - $start;
    $cpu = cpuMicros() - $cpu;
    $peak = memory_get_peak_usage() - $base;
    $verify($create($job, 'idq:{default}'));
    echo json_encode(compact('class', 'iterations', 'elapsed', 'cpu', 'peak'), JSON_THROW_ON_ERROR).PHP_EOL;
}
