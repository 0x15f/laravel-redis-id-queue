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
    throw new RuntimeException('Accepted invalid IQ4 frame');
}

// Keep the fixture independent of the writer's field table.
$payload = [
    'uuid' => 'original', 'displayName' => 'Order', 'job' => 'Illuminate\Queue\CallQueuedHandler@call',
    'maxTries' => 2, 'maxExceptions' => null, 'failOnTimeout' => false, 'countCrashesAsExceptions' => true,
    'backoff' => '1,10', 'timeout' => 30, 'retryUntil' => null, 'deleteWhenMissingModels' => false,
    'data' => ['commandName' => 'ImportOrder', 'command' => 'O:opaque', 'batchId' => 'batch'],
    'createdAt' => 1700000000, 'id' => 'different', 'attempts' => 3, 'delay' => 17,
];
$extra = ['type' => 'job', 'tags' => ['supplier:é', "x\0y"], 'silenced' => true, 'pushedAt' => '1700000000.21'];
$reader = new Codec('none');
$writer = Codec::forConnection(['codec' => 'none', 'compact_metadata' => true]);

foreach ([$payload, $payload + $extra] as $index => $original) {
    $frame = $writer->encode($original);
    check($reader->decode($frame) === $original, 'Metadata round trip');
    // Original IQ4 writer, before switching to a single list allocation.
    $legacy = $original;
    $legacy['data'] = array_values($original['data']);
    $body = serialize(array_values($legacy));
    $prefix = "IQ\x04\x00".pack('N', strlen(serialize($original)));
    $mode = chr(1 + 4 * $index);
    check($frame === $prefix.hash('crc32b', $prefix.$mode.$body, true).$mode.$body,
        'IQ4 bytes changed after converting the payload to a list');
    check(substr($frame, 0, 4) === "IQ\x04\x00" && ord($frame[12]) === 1 + 4 * $index, 'Wrong IQ4 layout');
    check(strlen($frame) < strlen($reader->encode($original)) && ! str_contains($frame, 'maxExceptions'), 'Keys retained');
    check($writer->decode($reader->encode($original)) === $original, 'Legacy IQ1 not readable');
    check(unpack('N', $frame, 4)[1] === strlen(serialize($original)), 'Changed migration budget');
    foreach ([0, 1, 2, 3, 6, 7, 8, 11, 12, 13, strlen($frame) - 1] as $i) {
        $bad = $frame;
        $bad[$i] = $bad[$i] ^ "\x01";
        reject($bad);
    }
    reject(substr($frame, 0, 13));
    reject(substr($frame, 0, -1));
    reject($frame.'x');

    // Recompute the CRC to exercise structural checks independently.
    $values = unserialize(substr($frame, 13), ['allowed_classes' => false]);
    $badData = $values;
    $badData[11] = ['job', 'command'];
    foreach ([array_slice($values, 1), array_reverse($values, true), $badData] as $bad) {
        $body = serialize($bad);
        $delta = strlen(serialize($original)) - strlen($frame) + 13;
        $prefix = "IQ\x04\x00".pack('N', strlen($body) + $delta);
        reject($prefix.hash('crc32b', $prefix.$frame[12].$body, true).$frame[12].$body);
    }

    foreach (['zstd', 'lz4'] as $codec) {
        $plain = $original;
        $plain['data']['command'] .= str_repeat("é\0\xff", 4096);
        $size = strlen(serialize($plain));
        $encoded = (new Codec($codec, $size, compactMetadata: true))->encode($plain);
        check(Codec::compression($encoded) === $codec && $reader->decode($encoded) === $plain, 'Plain compression');
        check(Codec::compression((new Codec($codec, $size + 1, compactMetadata: true))->encode($plain)) === 'none',
            'Threshold must apply to original bytes');
        check(unpack('N', $encoded, 4)[1] === $size, 'Compressed migration budget');
        foreach (['aes-256-cbc', 'aes-256-gcm'] as $algorithm) {
            $cipher = new Encrypter(random_bytes(32), $algorithm);
            Container::getInstance()->instance(Cipher::class, $cipher);
            $input = str_repeat("secret\0\xff", 4096);
            $encrypted = $original;
            $encrypted['data']['command'] = $cipher->encrypt($input);
            foreach ([[false, false, 1], [true, false, 2], [false, true, 3], [true, true, 3]] as [$compress, $pack, $mode]) {
                $codecWriter = new Codec($codec, 1024, $compress, [], $pack, true);
                $bytes = $codecWriter->encode($encrypted);
                check(ord($bytes[2]) === 4 && ord($bytes[12]) === $mode + $index * 4, 'Wrong encryption mode');
                check(Codec::compression($bytes) === ($compress ? $codec : 'none'), 'Wrong encrypted codec');
                check(! str_contains($bytes, 'secret'), 'Exposed command');
                check(unpack('N', $bytes, 4)[1] === strlen(serialize($encrypted)), 'Encrypted migration budget');
                [$decoded, $snapshot] = $reader->decodeMigrating($bytes);
                check($cipher->decrypt($decoded['data']['command']) === $input, 'Changed encrypted command');
                check($snapshot && $snapshot() === $decoded, 'Invalid migration snapshot');
                if (! $compress) {
                    check($decoded === $encrypted, 'Changed ciphertext during metadata packing');
                }
                $decoded['data']['command'] = $encrypted['data']['command'];
                check($decoded === $encrypted, 'Changed encrypted metadata');
                $bytes[12] = $bytes[12] ^ "\x04";
                reject($bytes);
            }
            $excluded = (new Codec($codec, 0, true, ['Order'], true, true))->encode($encrypted);
            check(Codec::compression($excluded) === 'none' && $reader->decode($excluded) === $encrypted,
                'Changed excluded command');
        }
    }
}

$custom = $payload;
$custom['data']['extra'] = ['nested' => true];
$ref = $payload;
$ref['data']['command'] = &$command;
$command = 'O:unchanged';
foreach ([$payload + ['illuminate:log:context' => ['trace' => 'id']], $custom, $ref,
    array_reverse($payload, true), array_slice($payload, 0, -1), ['job' => 'service@handle']] as $input) {
    $bytes = $writer->encode($input);
    check($bytes === $reader->encode($input) && $reader->decode($bytes) === $input, 'Unsafe layout conversion');
}

echo "PASS $checks IQ4 metadata checks\n";
