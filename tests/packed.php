<?php

declare(strict_types=1);

use IdQueue\Codec;
use IdQueue\PackedCommand;
use Illuminate\Container\Container;
use Illuminate\Contracts\Encryption\Encrypter as Cipher;
use Illuminate\Encryption\Encrypter;

$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', __DIR__.'/../src/');

function check(bool $valid, string $message): void
{
    if (! $valid) {
        throw new RuntimeException($message);
    }
}

function reject(Codec $reader, string $frame): void
{
    try {
        $reader->decode($frame);
    } catch (LengthException|UnexpectedValueException) {
        return;
    }

    throw new RuntimeException('Invalid packed frame accepted');
}

function packedFrame(array $payload, int $size): string
{
    $prefix = "IQ\x03\x00".pack('N', $size);
    $body = serialize($payload);

    return $prefix.hash('crc32b', $prefix.$body, true).$body;
}

$reader = new Codec('none');
$plain = new Codec('none', packEncrypted: true);
$compressed = new Codec('zstd', 0, true, packEncrypted: true);
foreach (['aes-128-cbc', 'aes-256-cbc', 'aes-128-gcm', 'aes-256-gcm'] as $algorithm) {
    $cipher = new Encrypter(Encrypter::generateKey($algorithm), $algorithm);
    Container::getInstance()->instance(Cipher::class, $cipher);
    foreach ([1, 15, 16, 17, 255, 1024, 65536] as $n) {
        $input = random_bytes($n);
        $original = $cipher->encrypt($input);
        $payload = [
            'job' => 'Illuminate\Queue\CallQueuedHandler@call',
            'data' => ['commandName' => 'Order', 'command' => $original],
            'metadata' => [true, null, 1.23456789012345, "abc\0def"],
        ];
        $encoded = $plain->encode($payload);
        check($reader->decode($encoded) === $payload, 'Packing altered the original command or metadata');
        if ($n >= 255) {
            check(str_starts_with($encoded, "IQ\x03\x00"), 'Expected packed bytes without compression');
            check(strlen($encoded) * 100 <= strlen(serialize($payload)) * 95, 'Insufficient savings');
        }
    }

    // The reader may be a CLI worker with a different serialize_precision
    // than a producer. Wire length must not depend on the local float format.
    $precision = ini_get('serialize_precision');
    try {
        ini_set('serialize_precision', '3');
        check($reader->decode($encoded) === $payload, 'Precision-dependent packed length check');
    } finally {
        ini_set('serialize_precision', $precision);
    }

    $before = $payload;
    $input = str_repeat("catalog\0\xff", 4096);
    $payload['data']['command'] = $cipher->encrypt($input);
    $frame = $compressed->encode($payload);
    check(str_starts_with($frame, "IQ\x03\x01"), 'Expected packed Zstd frame');
    check($cipher->decrypt($reader->decode($frame)['data']['command']) === $input, 'Decrypted bytes changed');
    foreach ([$plain, $compressed] as $writer) {
        $delayed = $writer->encode(['id' => 'schedule'] + $payload);
        check($reader->migrationFields($delayed, 0, $eager) === ['schedule', 0, ''] && $eager === null,
            'Could not project a packed migration');
    }
    foreach ([0, 2, 3, 7, 8, 11, 15, strlen($frame) - 1] as $index) {
        $bad = $frame;
        $bad[$index] = $bad[$index] ^ "\x01";
        reject($reader, $bad);
    }
    reject($reader, substr($frame, 0, -1));

    // An unrecognized representation must retain the exact original bytes.
    foreach (['custom:'.str_repeat('abc', 1024), $original."\n", base64_encode('unrecognized')] as $custom) {
        $payload['data']['command'] = $custom;
        $frame = $plain->encode($payload);
        check(str_starts_with($frame, "IQ\x01\x00") && $reader->decode($frame) === $payload, 'Unexpected conversion');
    }
    $referenced = $before;
    $referenced['data']['command'] = &$original;
    $plain->encode($referenced);
    check($original === $before['data']['command'], 'Changed referenced command');

    $bad = $before;
    $size = strlen(serialize($before));
    foreach ([null, [], ['a', 'b', 'c'], ['iv', 1, false], array_fill(0, 4, 'test')] as $parts) {
        $bad['data']['command'] = $parts;
        reject($reader, packedFrame($bad, $size));
    }
    $bad['data']['command'] = PackedCommand::pack($original);
    reject($reader, packedFrame($bad, $size - 1));
    reject($reader, packedFrame($bad, $size + 1));
    reject($reader, packedFrame($bad, 33554433));
    $bad['job'] = 'DifferentHandler';
    reject($reader, packedFrame($bad, $size));
    echo "PASS packed command round trip, storage bounds and fallback ($algorithm)\n";
}

// Compare with the full round trip at every byte of a complete or padded
// group, including bytes that PHP accepts as insignificant whitespace.
foreach (['a', 'ab', 'abc'] as $tail) {
    $original = base64_encode(str_repeat('abc', 22).$tail);
    for ($index = 0; $index < strlen($original); $index++) {
        for ($byte = 0; $byte < 256; $byte++) {
            $sample = $original;
            $sample[$index] = chr($byte);
            $raw = base64_decode($sample);
            $expected = base64_encode($raw) === $sample ? $raw : null;
            check(PackedCommand::decodeBase64($sample) === $expected, 'Base64 round trip changed');
        }
    }
}

// Exercise both canonicality checks, including forms PHP's strict decoder
// can decode but would spell differently when re-encoded.
// Each 12-byte segment preserves the padding of both layers.
foreach ([0, 131072] as $repeat) {
    $prefix = '{"iv":"test","value":"'.str_repeat('QUJDQUJDQUJD', $repeat);
    $suffix = '","mac":"test"}';
    $command = base64_encode($prefix.'Zg=='.$suffix);
    check(PackedCommand::pack($command) !== null, 'Canonical padded command rejected');
    foreach (['Z!g==', 'Z=g=', 'Zg', 'Zh==', "Z\tg=="] as $tail) {
        check(PackedCommand::pack(base64_encode($prefix.$tail.$suffix)) === null, 'Invalid inner Base64 accepted');
    }
    foreach (['!', '=', "\t"] as $insert) {
        check(PackedCommand::pack(substr_replace($command, $insert, 8, 0)) === null, 'Invalid outer Base64 accepted');
    }
    check(PackedCommand::pack(rtrim($command, '=')) === null, 'Unpadded outer Base64 accepted');
    unset($prefix, $command);
}

// The first fragment must align both Base64 streams, whatever the prefix
// length. The final fragment may need zero, one or two padding bytes.
foreach ([0, 1, 2] as $extra) {
    foreach ([1048575, 1048576, 1048577, 1179648, 1179651, 1179654, 4194304, 4194305] as $bytes) {
        $parts = [
            '{"iv":"'.str_repeat('x', 24 + $extra).'","value":"',
            random_bytes($bytes),
            '","mac":"test"}',
        ];
        $command = base64_encode($parts[0].base64_encode($parts[1]).$parts[2]);
        check(PackedCommand::pack($command."\n") === null, 'Noncanonical outer encoding accepted');
        $malformed = base64_encode($parts[0].base64_encode($parts[1])."\n".$parts[2]);
        check(PackedCommand::pack($malformed) === null, 'Noncanonical inner encoding accepted');
        unset($malformed);
        $stored = strlen(serialize($parts));
        $length = strlen(serialize($command));
        check(PackedCommand::pack($command) === $parts, 'Packing large ciphertext changed its bytes');
        check(PackedCommand::unpack($parts, $stored, $length, true) === $command, 'Large command changed');
        try {
            PackedCommand::unpack($parts, $stored, $length - 1, true);
            throw new RuntimeException('Incorrect large command size accepted');
        } catch (LengthException) {
        }
    }
}
echo "PASS large packed command alignment and size checks\n";
