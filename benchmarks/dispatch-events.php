<?php

declare(strict_types=1);

use IdQueue\EventJson;
use IdQueue\PendingPayload;

// Time only construction of the two raw event strings for reusable payloads.
// Snapshot selection happens before timing. No Redis, codec or encryption work.
if (! isset($argv[4]) || ! in_array($argv[3], ['previous', 'current'], true)) {
    throw new InvalidArgumentException('Pass Horizon, package root, previous/current and trial number');
}
require $argv[1].'/src/JobPayload.php';
require $argv[2].'/src/EventJson.php';
require $argv[2].'/src/PackedCommand.php';
require $argv[2].'/src/PendingPayload.php';
$variant = $argv[3];
$trial = (int) $argv[4];
if (((new ReflectionMethod(EventJson::class, 'encode'))->getNumberOfParameters() === 2) !== ($variant === 'current')) {
    throw new RuntimeException('Wrong event encoder');
}

function cpuMicros(): int
{
    $usage = getrusage();

    return 1000000 * ($usage['ru_utime.tv_sec'] + $usage['ru_stime.tv_sec'])
        + $usage['ru_utime.tv_usec'] + $usage['ru_stime.tv_usec'];
}

function strings(array $payload, array $extra, bool $splice): array
{
    $raw = $splice ? EventJson::encode($payload, throw: false) : json_encode($payload, JSON_UNESCAPED_UNICODE);
    $pending = new PendingPayload('{}');
    $pending->decoded = $payload;
    $pending->set($extra);

    return [$raw, $pending->materialize($raw)->value];
}

$extra = ['type' => 'job', 'tags' => ['shop:42'], 'silenced' => false, 'pushedAt' => '1750000000.123'];
$sizes = [4096, 16384, 65536, 262144, 1048576];
foreach ($trial % 2 ? $sizes : array_reverse($sizes) as $size) {
    foreach (['base64', 'serialized', 'unicode'] as $kind) {
        $command = match ($kind) {
            'base64' => base64_encode(base64_encode(str_repeat('foo', intdiv(3 * $size, 16)))),
            'serialized' => 'O:'.str_repeat('a"/\\', intdiv($size, 4) - 1).'zz',
            'unicode' => 'O:'.str_repeat('café😀', intdiv($size - 2, 9)),
        };
        $command = str_pad($command, $size, 'x');
        $payload = ['uuid' => 'probe', 'job' => 'Illuminate\Queue\CallQueuedHandler@call',
            'displayName' => 'Probe', 'data' => ['commandName' => 'Probe', 'command' => $command], 'attempts' => 0];
        $expected = [json_encode($payload, JSON_UNESCAPED_UNICODE), json_encode($payload + $extra)];
        $splice = $variant === 'current' && $kind === 'base64' && $size >= 16384;
        if (strlen($command) !== $size || strings($payload, $extra, $splice) !== $expected) {
            throw new RuntimeException('Incorrect event bytes');
        }
        $iterations = intdiv(8 * 1024 * 1024, $size);
        $base = memory_get_usage();
        memory_reset_peak_usage();
        $start = cpuMicros();
        for ($i = 0; $i < $iterations; $i++) {
            $result = strings($payload, $extra, $splice);
            unset($result);
        }
        $cpu = cpuMicros() - $start;
        $peak = memory_get_peak_usage() - $base;
        if (strings($payload, $extra, $splice) !== $expected) {
            throw new RuntimeException('Changed event bytes');
        }
        echo json_encode(compact('trial', 'variant', 'size', 'kind', 'iterations', 'cpu', 'peak'), JSON_THROW_ON_ERROR).PHP_EOL;
    }
}
