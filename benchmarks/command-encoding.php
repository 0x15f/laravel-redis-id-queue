<?php

declare(strict_types=1);

use IdQueue\EventJson;
use IdQueue\PackedCommand;

// Run each version in a fresh PHP process. No Redis, Laravel or cipher work.
if ($argc !== 4 || PHP_VERSION_ID < 80400 || ! in_array($argv[2], ['previous', 'candidate'], true)) {
    throw new InvalidArgumentException('Use PHP 8.4+ with a package path, previous/candidate and trial number.');
}
require $argv[1].'/src/EventJson.php';
require $argv[1].'/src/PackedCommand.php';

function micros(): int
{
    $r = getrusage();

    return 1000000 * ($r['ru_utime.tv_sec'] + $r['ru_stime.tv_sec']) + $r['ru_utime.tv_usec'] + $r['ru_stime.tv_usec'];
}

function measure(string $case, string $command, Closure $call, string|array $expected): void
{
    global $argv;
    if ($call() !== $expected) {
        throw new RuntimeException("Unexpected $case output");
    }
    $n = max(8, intdiv(8388608, strlen($command)));
    $heap = memory_get_usage();
    memory_reset_peak_usage();
    $start = micros();
    for ($i = 0; $i < $n; $i++) {
        $call();
    }
    $elapsed = micros() - $start;
    $peak = memory_get_peak_usage() - $heap;
    if ($call() !== $expected || min($elapsed, $peak) <= 0) {
        throw new RuntimeException("Invalid $case measurement");
    }
    printf("%s,%d,%s,%d,%d,%.4f,%d\n", $argv[2], $argv[3], $case, strlen($command), $n, $elapsed / $n, $peak);
}

foreach ([2048, 16384, 65536, 1048576, 4194304] as $bytes) {
    $parts = ['{"iv":"'.str_repeat('a', 24).'","value":"',
        str_repeat(implode('', array_map(chr(...), range(0, 255))), intdiv($bytes, 256)),
        '","mac":"'.str_repeat('b', 64).'","tag":""}'];
    $command = base64_encode($parts[0].base64_encode($parts[1]).$parts[2]);
    measure('pack', $command, fn () => PackedCommand::pack($command), $parts);
    foreach (['base64', 'slash', 'plain'] as $kind) {
        $data = ['id' => 'sample', 'data' => ['command' => match ($kind) {
            'base64' => $command,
            'slash' => substr_replace($command, '/', -1),
            'plain' => 'O:'.str_repeat('a"/b', intdiv(strlen($command), 4) - 1).'xy',
        }], 'tags' => ['tag:42']];
        $flags = JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR;
        $expected = json_encode($data, $flags);
        measure("eager-$kind", $command, fn () => EventJson::encode($data), $expected);
        if (strlen($command) >= 16384) {
            measure("snapshot-$kind", $command, fn () => EventJson::capture($data, $flags)->value(), $expected);
        }
        unset($expected, $data);
    }
    unset($parts, $command);
}
