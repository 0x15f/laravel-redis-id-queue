<?php

declare(strict_types=1);

use IdQueue\PendingPayload;

// Isolate the final Horizon JSON construction from dispatch, Redis and compression.
require $argv[1].'/vendor/autoload.php';
require __DIR__.'/../src/PendingPayload.php';
require __DIR__.'/Fixtures.php';

function cpuMicros(): int
{
    $usage = getrusage();

    return ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec']) * 1_000_000
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

echo "field_bytes,content,repeat,method,iterations,php_us,peak_B\n";
foreach ([4096, 65536, 1048576] as $size) {
    foreach (['catalog', 'mixed', 'unicode'] as $kind) {
        $data = $kind === 'unicode' ? str_repeat('é', intdiv($size, 2)) : Fixtures::make($kind, $size, 1);
        $pending = new PendingPayload('{}');
        $pending->decoded = ['job' => 'Example', 'data' => ['command' => serialize($data)]];
        $original = json_encode($pending->decoded, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);
        $pending->set(['type' => 'job', 'tags' => ['import:é'], 'silenced' => false, 'pushedAt' => '1700000000.1234']);
        $expected = json_encode($pending->decoded, JSON_THROW_ON_ERROR);
        $iterations = intdiv(8 * 1024 * 1024, $size);
        $modes = ['encode' => null, 'reuse' => $original];
        foreach ($modes as $json) {
            if ($pending->materialize($json)->value !== $expected) {
                throw new RuntimeException('Horizon JSON changed');
            }
        }
        for ($repeat = 1; $repeat <= 6; $repeat++) {
            foreach ($modes as $mode => $json) {
                memory_reset_peak_usage();
                $base = memory_get_usage();
                $event = $pending->materialize($json);
                $peak = memory_get_peak_usage() - $base;
                unset($event);
                $start = cpuMicros();
                for ($i = 0; $i < $iterations; $i++) {
                    $pending->materialize($json);
                }
                $cpu = (cpuMicros() - $start) / $iterations;
                printf("%d,%s,%d,%s,%d,%.4f,%d\n", $size, $kind, $repeat, $mode, $iterations, $cpu, $peak);
            }
            $modes = array_reverse($modes, true);
        }
    }
}
