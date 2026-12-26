<?php

declare(strict_types=1);

use IdQueue\Codec;
use Illuminate\Container\Container;
use Illuminate\Contracts\Encryption\Encrypter as Cipher;
use Illuminate\Encryption\Encrypter;

$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');
require __DIR__.'/Fixtures.php';

final class InventoryUpdate
{
    public function __construct(public string $products) {}
}

function cpuTime(): int
{
    $time = getrusage();

    return ($time['ru_utime.tv_sec'] + $time['ru_stime.tv_sec']) * 1000000
        + $time['ru_utime.tv_usec'] + $time['ru_stime.tv_usec'];
}

function sample(Codec $codec, array $input, int $count, bool $encode): array
{
    memory_reset_peak_usage();
    $before = memory_get_usage();
    $start = cpuTime();
    for ($i = 0; $i < $count; $i++) {
        $out = $encode ? $codec->encode($input[$i % 8]) : $codec->decode($input[$i % 8]);
        unset($out);
    }

    return [cpuTime() - $start, memory_get_peak_usage() - $before];
}

// Both modes run inside one process with the same inputs and decoder.
$cipher = new Encrypter(random_bytes(32), 'aes-256-cbc');
Container::getInstance()->instance(Cipher::class, $cipher);
$writers = [
    4 => new Codec('zstd', 1024, true, [], true, true),
    5 => new Codec('zstd', 1024, true, [], true, true, true),
];
echo "size,encrypted,trial,version,phase,count,cpu_us,extra_B\n";
foreach ([256 => 1024, 4096 => 256, 65536 => 32] as $size => $count) {
    foreach ([false, true] as $encrypted) {
        $payloads = $frames = [];
        for ($i = 0; $i < 8; $i++) {
            $uuid = sprintf('a8fb839d-1613-4b19-a6aa-%012d', $i);
            $command = serialize(new InventoryUpdate(Fixtures::make($size === 65536 ? 'mixed' : 'catalog', $size, $i)));
            $payloads[] = $job = [
                'uuid' => $uuid, 'displayName' => InventoryUpdate::class, 'job' => 'Illuminate\Queue\CallQueuedHandler@call',
                'maxTries' => 4, 'maxExceptions' => 2, 'failOnTimeout' => false, 'countCrashesAsExceptions' => false,
                'backoff' => null, 'timeout' => 12, 'retryUntil' => null, 'deleteWhenMissingModels' => false,
                'data' => ['commandName' => InventoryUpdate::class,
                    'command' => $encrypted ? $cipher->encrypt($command) : $command, 'batchId' => null],
                'createdAt' => 1700000000, 'id' => $uuid, 'attempts' => 0, 'delay' => null,
                'type' => 'job', 'tags' => ['bench:catalog'], 'silenced' => false, 'pushedAt' => '1700000000.21',
            ];
            foreach ($writers as $version => $codec) {
                $frames[$version][] = $frame = $codec->encode($job);
                $restored = $codec->decode($frame);
                if ($encrypted && $cipher->decrypt($restored['data']['command']) === $command) {
                    $restored['data']['command'] = $job['data']['command'];
                }
                if ($job !== $restored || ord($frame[2]) !== $version
                    || ord($frame[12]) !== ($encrypted ? 7 : 5)
                    || Codec::compression($frame) !== ($size === 256 ? 'none' : 'zstd')) {
                    throw new RuntimeException('Unexpected frame or job.');
                }
            }
        }
        foreach (['encode', 'decode'] as $phase) {
            for ($trial = 1; $trial <= 12; $trial++) {
                foreach ($trial % 2 ? [4, 5] : [5, 4] as $version) {
                    [$cpu, $peak] = sample($writers[$version], $phase === 'encode' ? $payloads : $frames[$version],
                        $count, $phase === 'encode');
                    echo implode(',', [$size, (int) $encrypted, $trial, $version, $phase, $count, $cpu, $peak])."\n";
                }
            }
        }
    }
}
