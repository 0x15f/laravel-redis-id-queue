<?php

declare(strict_types=1);

use IdQueue\DashboardPayload;
use IdQueue\EventJson;
use Laravel\Horizon\JobPayload;

if (PHP_VERSION_ID < 80400 || ! isset($argv[1])) {
    throw new RuntimeException('Use PHP 8.4 or later and supply the Horizon checkout.');
}
$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

function cpu(): int
{
    $t = getrusage();

    return 1000000 * ($t['ru_utime.tv_sec'] + $t['ru_stime.tv_sec'])
        + $t['ru_utime.tv_usec'] + $t['ru_stime.tv_usec'];
}

echo "command_bytes,reads_raw,defer,repeat,iterations,cpu_us,peak_extra_B\n";
foreach ([4096, 16384, 65536, 1048576] as $n) {
    $payload = ['uuid' => 'test', 'displayName' => 'App\Jobs\Example', 'tags' => [], 'attempts' => 1,
        'data' => ['command' => str_repeat('example/', intdiv($n, 8))]];
    $flags = JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE;
    $expected = json_encode($payload, $flags);
    $count = min(1000, intdiv(8388608, $n));
    foreach ([false, true] as $read) {
        for ($repeat = 0; $repeat <= 8; $repeat++) {
            foreach ($repeat % 2 ? [true, false] : [false, true] as $defer) {
                $start = memory_get_usage();
                memory_reset_peak_usage();
                $before = cpu();
                for ($i = 0; $i < $count; $i++) {
                    $original = new JobPayload('{}');
                    $snapshot = $defer ? EventJson::capture($payload, $flags) : null;
                    if ($snapshot) {
                        $event = $snapshot->dashboard($payload, 'redis', 'orders');
                    } else {
                        $original->decoded = $payload;
                        $original->value = json_encode($payload, $flags);
                        $event = new DashboardPayload($original, 'redis', 'orders');
                    }
                    if ($event->id() !== 'test' || $event->tags() || ($read && $event->value !== $expected)) {
                        throw new RuntimeException('Listener saw a different payload');
                    }
                    unset($event, $original, $snapshot);
                }
                $elapsed = cpu() - $before;
                $peak = memory_get_peak_usage() - $start;
                if ($repeat > 0) {
                    printf("%d,%d,%d,%d,%d,%.3f,%d\n", $n, $read, $defer, $repeat, $count, $elapsed / $count, $peak);
                }
            }
        }
    }
}
