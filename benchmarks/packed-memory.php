<?php

declare(strict_types=1);

use IdQueue\PackedCommand;

// php -d memory_limit=512M benchmarks/packed-memory.php /path/to/package
require ($argv[1] ?? dirname(__DIR__)).'/src/PackedCommand.php';

function cpuMicros(): int
{
    $usage = getrusage();

    return 1000000 * ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec'])
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

echo "ciphertext_bytes,mode,repeat,iterations,cpu_us,peak_extra_bytes\n";
foreach ([4096, 65536, 524288, 1048576, 4194304, 12582912] as $bytes) {
    // Opaque bytes only. This measures the transport layer in isolation.
    $parts = [
        '{"iv":"'.str_repeat('a', 24).'","value":"',
        random_bytes($bytes),
        '","mac":"'.str_repeat('b', 64).'","tag":""}',
    ];
    $command = base64_encode($parts[0].base64_encode($parts[1]).$parts[2]);
    $size = strlen(serialize($command));
    $packedSize = strlen(serialize($parts));
    $iterations = max(1, min(5000, intdiv(16777216, $bytes)));
    foreach (['read', 'invalid', 'write'] as $mode) {
        for ($repeat = 0; $repeat <= 7; $repeat++) {
            $cpu = cpuMicros();
            $start = memory_get_usage();
            memory_reset_peak_usage();
            for ($i = 0; $i < $iterations; $i++) {
                if ($mode === 'read') {
                    $value = PackedCommand::unpack($parts, $packedSize, $size, true);
                    if ($i === 0 && $value !== $command) {
                        throw new RuntimeException('Decoded command changed');
                    }
                    unset($value);
                } elseif ($mode === 'invalid') {
                    try {
                        PackedCommand::unpack($parts, $packedSize, $size - 1, true);
                        throw new RuntimeException('Invalid size accepted');
                    } catch (LengthException $error) {
                        unset($error);
                    }
                } else {
                    $value = PackedCommand::pack($command);
                    if ($i === 0 && $value !== $parts) {
                        throw new RuntimeException('Packed bytes changed');
                    }
                    unset($value);
                }
            }
            $peak = memory_get_peak_usage() - $start;
            $cpu = cpuMicros() - $cpu;
            if ($repeat) {
                printf("%d,%s,%d,%d,%.3f,%d\n", $bytes, $mode, $repeat, $iterations, $cpu / $iterations, $peak);
            }
        }
    }
}
