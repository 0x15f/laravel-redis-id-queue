<?php

declare(strict_types=1);

use IdQueue\EventJson;

require __DIR__.'/../src/EventJson.php';
require __DIR__.'/../src/PackedCommand.php';

function cpuMicros(): int
{
    $usage = getrusage();

    return 1000000 * ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec'])
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

// Isolate JSON construction after decoding a frame. No job, cipher or Redis
// cost is included. Use one fixed input per pair and compare every byte.
echo "command_bytes,kind,repeat,variant,iterations,cpu_us,peak_extra_B\n";
foreach ([4096, 16384, 65536, 1048576] as $size) {
    foreach (['safe', 'slash', 'serialized'] as $kind) {
        $command = base64_encode(base64_encode(random_bytes(intdiv($size * 9, 16))));
        if ($kind === 'slash') {
            $command[$size - 1] = '/';
        } elseif ($kind === 'serialized') {
            $command = 'O:'.str_repeat('abc/def"', intdiv($size, 8) - 1).'abcdef';
        }
        if (strlen($command) !== $size || ($kind === 'safe' && str_contains($command, '/'))) {
            throw new RuntimeException('Unexpected sample bytes');
        }
        $payload = ['uuid' => 'event', 'displayName' => 'App\Jobs\Probe', 'tags' => ['shop:42'],
            'data' => ['commandName' => 'App\Jobs\Probe', 'command' => $command], 'attempts' => 1];
        $flags = JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR;
        $expected = json_encode($payload, $flags);
        $iterations = min(1000, intdiv(4194304, $size));
        for ($repeat = 0; $repeat <= 8; $repeat++) {
            foreach ($repeat % 2 ? ['native', 'delivery'] : ['delivery', 'native'] as $variant) {
                $start = memory_get_usage();
                memory_reset_peak_usage();
                $before = cpuMicros();
                for ($i = 0; $i < $iterations; $i++) {
                    $json = $variant === 'native' ? json_encode($payload, $flags) : EventJson::encode($payload);
                    if ($json !== $expected) {
                        throw new RuntimeException('Unexpected event JSON');
                    }
                    unset($json);
                }
                $elapsed = cpuMicros() - $before;
                $peak = memory_get_peak_usage() - $start;
                if ($repeat > 0) {
                    printf("%d,%s,%d,%s,%d,%.3f,%d\n", $size, $kind, $repeat, $variant,
                        $iterations, $elapsed / $iterations, $peak);
                }
            }
        }
    }
}
