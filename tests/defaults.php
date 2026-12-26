<?php

declare(strict_types=1);

use IdQueue\Codec;
use Illuminate\Container\Container;
use Illuminate\Contracts\Encryption\Encrypter as Cipher;
use Illuminate\Encryption\Encrypter;

$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

$checks = 0;
function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
    $GLOBALS['checks']++;
}

function reject(string $frame): void
{
    try {
        (new Codec('none'))->decode($frame);
    } catch (LengthException|UnexpectedValueException) {
        check(true, 'Rejected');
        return;
    }
    throw new RuntimeException('Accepted invalid IQ5 frame');
}

// Construct independent fixtures, including malformed bodies with a valid CRC.
function frame(int $mode, int $size, array $values): string
{
    $prefix = "IQ\x05\x00".pack('N', $size);
    $body = serialize($values);

    return $prefix.hash('crc32b', $prefix.chr($mode).$body, true).chr($mode).$body;
}

$uuid = '6cb23482-03e6-4606-8deb-f34bfd49c235';
$job = [
    'uuid' => $uuid, 'displayName' => 'Order', 'job' => 'Illuminate\Queue\CallQueuedHandler@call',
    'maxTries' => 4, 'maxExceptions' => 2, 'failOnTimeout' => false, 'countCrashesAsExceptions' => false,
    'backoff' => '1,10', 'timeout' => 12, 'retryUntil' => 1710200000, 'deleteWhenMissingModels' => false,
    'data' => ['commandName' => 'ImportOrder', 'command' => 'O:opaque', 'batchId' => 'group'],
    'createdAt' => 1700000000, 'id' => $uuid, 'attempts' => 0, 'delay' => 31,
];
$laravel12 = $job;
unset($laravel12['countCrashesAsExceptions'], $laravel12['deleteWhenMissingModels']);
$horizon = ['type' => 'job', 'tags' => ['é', "a\0b"], 'silenced' => false, 'pushedAt' => '1700000000.81'];
$reader = Codec::forConnection(['codec' => 'none']);
$iq4 = new Codec('none', compactMetadata: true);
$writer = Codec::forConnection(['codec' => 'none', 'compact_defaults' => true]);
$both = new Codec('none', compactMetadata: true, compactDefaults: true);

foreach ([$job, $job + $horizon, $laravel12, $laravel12 + $horizon] as $index => $payload) {
    $layout = $index * 4;
    $values = [$uuid, 'Order', 4, 2, '1,10', 12, 1710200000, ['ImportOrder', 'O:opaque', 'group'], 1700000000, 31];
    if ($layout & 4) {
        array_push($values, $horizon['tags'], $horizon['pushedAt']);
    }
    $size = strlen(serialize($payload));
    $bytes = frame($layout + 1, $size, $values);
    check($writer->encode($payload) === $bytes && $both->encode($payload) === $bytes, 'Unexpected IQ5 bytes');
    check($reader->decode($bytes) === $payload, 'Reader with writer flags off failed to restore original keys');
    check(substr($reader->encode($payload), 0, 3) === "IQ\x01", 'IQ5 must be opt-in');
    $previous = $iq4->encode($payload);
    check(ord($previous[2]) === ($index < 2 ? 4 : 1) && strlen($bytes) < strlen($previous), 'Legacy writer changed');
    check($writer->decode($previous) === $payload, 'Cannot read previous frames');
    check($reader->migrationFields($bytes, 6, $eager) === [$uuid, 6, $payload['pushedAt'] ?? ''] && $eager === null,
        'Wrong migration fields');

    // An exact match is required, even when loosely equal values serialize differently.
    $changes = ['job' => 'service@handle', 'id' => strrev($uuid), 'attempts' => '0', 'failOnTimeout' => 0,
        'countCrashesAsExceptions' => true, 'deleteWhenMissingModels' => null, 'type' => 'mail', 'silenced' => true];
    $variants = [array_replace($payload, ['uuid' => 'short', 'id' => 'short']),
        array_replace($payload, ['uuid' => null, 'id' => null]), array_replace($payload, ['attempts' => 1])];
    foreach (array_intersect_key($changes, $payload) as $key => $value) {
        $variants[] = array_replace($payload, [$key => $value]);
    }
    foreach ($variants as $variant) {
        check($writer->encode($variant) === $reader->encode($variant), 'Unsafe IQ5 fallback');
        $fallback = $both->encode($variant);
        check($fallback === $iq4->encode($variant) && $reader->decode($fallback) === $variant, 'Lost custom fields');
    }

    foreach ([2, 3, 7, 8, 12, 13, strlen($bytes) - 1] as $offset) {
        $bad = $bytes;
        $bad[$offset] = $bad[$offset] ^ "\x01";
        reject($bad);
    }
    reject(substr($bytes, 0, 13));
    reject(substr($bytes, 0, -1));
    reject($bytes.'x');
    reject(frame($layout, $size, $values));
    reject(frame($layout + 2, $size, $values));
    reject(frame($layout + 17, $size, $values));
    reject(frame($layout + 1, $size + 1, $values));
    reject(frame($layout + 1, 33554433, $values));
    $overhead = $size - strlen(serialize($values));
    foreach ([array_slice($values, 1), array_reverse($values, true), array_replace($values, [0 => 'short']),
        array_replace($values, [0 => null]), array_replace($values, [7 => ['ImportOrder', 'O:opaque']]),
        array_replace($values, [7 => $payload['data']])] as $bad) {
        reject(frame($layout + 1, $overhead + strlen(serialize($bad)), $bad));
    }

    foreach (['zstd', 'lz4'] as $codec) {
        $plain = $payload;
        $plain['data']['command'] .= str_repeat("é\0\xff", 4096);
        $size = strlen(serialize($plain));
        $bytes = (new Codec($codec, $size, compactDefaults: true))->encode($plain);
        check(Codec::compression($bytes) === $codec && $reader->decode($bytes) === $plain, 'Plain compression');
        check(ord($bytes[2]) === 5 && ord($bytes[12]) === $layout + 1 && unpack('N', $bytes, 4)[1] === $size,
            'Compressed layout or migration budget changed');
        check(Codec::compression((new Codec($codec, $size + 1, compactDefaults: true))->encode($plain)) === 'none',
            'Threshold must use the expanded payload size');
        foreach (['aes-256-cbc', 'aes-256-gcm'] as $algorithm) {
            $cipher = new Encrypter(random_bytes(32), $algorithm);
            Container::getInstance()->instance(Cipher::class, $cipher);
            // Leave enough distinct data after compression to meet the packing threshold.
            $input = str_repeat("secret\0\xff", 4096).implode(',', range(1, 300));
            $encrypted = $payload;
            $encrypted['data']['command'] = $cipher->encrypt($input);
            foreach ([[false, false, 1], [true, false, 2], [false, true, 3], [true, true, 3]] as [$compress, $pack, $mode]) {
                $encoder = new Codec($codec, 1024, $compress, [], $pack, compactDefaults: true);
                $bytes = $encoder->encode($encrypted);
                check(ord($bytes[2]) === 5 && ord($bytes[12]) === $layout + $mode,
                    "Wrong encrypted mode for $layout/$mode $algorithm $codec: ".ord($bytes[2]).'/'.ord($bytes[12]));
                check(Codec::compression($bytes) === ($compress ? $codec : 'none'), 'Wrong encrypted codec');
                check(! str_contains($bytes, 'secret') && unpack('N', $bytes, 4)[1] === strlen(serialize($encrypted)),
                    'Plaintext leak or wrong encrypted budget');
                [$decoded, $snapshot] = $reader->decodeMigrating($bytes);
                check($cipher->decrypt($decoded['data']['command']) === $input, 'Encrypted command changed');
                check($snapshot && $snapshot() === $decoded, 'Missing migration snapshot');
                if (! $compress) {
                    check($decoded === $encrypted, 'Uncompressed ciphertext changed');
                }
                $decoded['data']['command'] = $encrypted['data']['command'];
                check($decoded === $encrypted, 'Encrypted metadata changed');
            }
            $excluded = (new Codec($codec, 0, true, ['Order'], true, compactDefaults: true))->encode($encrypted);
            check($excluded === $writer->encode($encrypted), 'Excluded command was transformed');
        }
    }
}

$ref = $job;
$ref['id'] = &$ref['uuid'];
$nested = $job;
$nested['data']['commandName'] = &$nested['displayName'];
$custom = $job;
$custom['data']['extra'] = true;
foreach ([$ref, $nested, $custom, $job + ['retry_of' => 'parent'], array_reverse($job, true)] as $variant) {
    check($both->encode($variant) === $reader->encode($variant), 'Modified a custom or referenced payload');
}

// A job just over 32 MiB must still fail when its compact body would fit.
$large = $job;
$large['data']['command'] = '';
$length = 33554432 - strlen(serialize($large)) - 7;
$large['data']['command'] = str_repeat('O:', intdiv($length, 2) + 1);
try {
    $writer->encode($large);
    throw new RuntimeException('Accepted oversized expanded job');
} catch (LengthException) {
    check(true, 'Rejected');
}

echo "PASS $checks IQ5 default field checks\n";
