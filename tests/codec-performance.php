<?php

declare(strict_types=1);

use IdQueue\Codec;
use Illuminate\Container\Container;
use Illuminate\Contracts\Encryption\DecryptException;
use Illuminate\Contracts\Encryption\Encrypter as Cipher;
use Illuminate\Encryption\Encrypter;

require ($argv[1] ?? throw new InvalidArgumentException('Pass the path to the Horizon checkout.')).'/vendor/autoload.php';
require_once __DIR__.'/../src/Codec.php';
require_once __DIR__.'/../src/PackedCommand.php';

function check(bool $ok, string $message): void
{
    if (! $ok) {
        throw new RuntimeException($message);
    }
}

$cipher = new Encrypter(random_bytes(32), 'aes-256-cbc');
Container::getInstance()->instance(Cipher::class, $cipher);
$payload = [
    'job' => 'Illuminate\Queue\CallQueuedHandler@call',
    'data' => ['commandName' => 'Order', 'command' => ''],
    'nested' => ['a' => ["\0\xff", 123, false, null]],
];

foreach (['zstd', 'lz4'] as $name) {
    $codec = new Codec($name, 0, true);
    foreach ([1024, 4096, 65536, 1048576] as $length) {
        $input = str_repeat("order\0\xff\n", intdiv($length, 8));
        $payload['data']['command'] = $cipher->encrypt($input);
        $original = serialize($payload);
        $frame = $codec->encode($payload);
        check(str_starts_with($frame, "IQ\x02") && Codec::compression($frame) === $name, 'Expected compression');
        check(unpack('N', $frame, 4)[1] === strlen($original), 'Expanded byte count changed');
        check(serialize($payload) === $original, 'Original command mutated');
        $decoded = $codec->decode($frame);
        check($cipher->decrypt($decoded['data']['command']) === $input, 'Command changed');
        check($decoded['nested'] === $payload['nested'], 'Metadata changed');
        $delayed = $payload;
        unset($delayed['nested']);
        $delayed['id'] = 'probe';
        check($codec->migrationFields($codec->encode($delayed), 1, $eager) === ['probe', 1, ''] && $eager === null,
            'Migration could not validate an encrypted frame');
        unset($delayed);
    }

    // Application code can supply references even though Laravel JSON does not.
    $referenced = $payload;
    $command = $payload['data']['command'];
    $referenced['data']['command'] = &$command;
    $frame = $codec->encode($referenced);
    check($command === $payload['data']['command'], 'Referenced command mutated');
    check(unpack('N', $frame, 4)[1] === strlen(serialize($referenced)), 'Reference size changed');

    // Both a rejected inner frame and a large outer envelope must preserve
    // the exact original ciphertext in an uncompressed IQ1 fallback.
    foreach ([[random_bytes(65536), ''], [str_repeat('x', 1024), str_repeat('y', 65536)]] as [$input, $metadata]) {
        $fallback = $payload;
        $fallback['data']['command'] = $cipher->encrypt($input);
        $fallback['metadata'] = $metadata;
        $frame = $codec->encode($fallback);
        check(str_starts_with($frame, "IQ\x01\x00"), 'Expected uncompressed fallback');
        check(substr($frame, 12) === serialize($fallback), 'Fallback altered the original bytes');
    }

    $bad = $payload;
    $bad['data']['command'] = 'invalid';
    try {
        $codec->encode($bad);
        throw new RuntimeException('Unauthenticated ciphertext accepted');
    } catch (DecryptException) {
    }
}

// A listener can mutate a PHP reference through a shallow array copy.
$alias = 'original';
$frame = $codec->encode(['first' => &$alias, 'nested' => ['second' => &$alias], 'pad' => str_repeat('z', 8192)]);
[$migration, $reuse] = $codec->decodeMigrating($frame);
check($reuse === null, 'Shared references are unsafe across listener calls');
$field = 'same';
$shared = $codec->encode(['id' => 'shared', 'data' => ['command' => &$field], 'copy' => &$field]);
check($codec->migrationFields($shared, 1, $eager) === null && $eager['copy'] === $field,
    'Shared command deferred');
$badText = $codec->encode(['id' => 'invalid', 'data' => ['command' => "bad\xff"]]);
check($codec->migrationFields($badText, 1, $eager) === null && $eager['data']['command'] === "bad\xff",
    'Invalid command bypassed ordinary JSON handling');
$badMetadata = $codec->encode(['id' => 'invalid', 'data' => ['command' => 'valid'], 'tag' => "\xff"]);
try {
    $codec->migrationFields($badMetadata, 0, $eager);
    throw new RuntimeException('Invalid tag reached the migration update');
} catch (JsonException) {
}
foreach ([false, true] as $pack) {
    $codec = new Codec('zstd', 0, true, [], $pack);
    $payload['data']['command'] = $cipher->encrypt(str_repeat('secret', 8192));
    unset($payload['nested']);
    $payload['uuid'] = 'dispatch';
    $payload['id'] = 'other';
    $payload['pushedAt'] = '112.125';
    $frame = $codec->encode($payload);
    check($codec->migrationFields($frame, 3, $eager) === ['dispatch', 3, '112.125'] && $eager === null,
        'Migration did not project authenticated fields');
    $corrupt = $frame;
    $corrupt[8] = $corrupt[8] ^ "\x01";
    try {
        $codec->migrationFields($corrupt, 3, $eager);
        throw new RuntimeException('Invalid checksum reached the migration update');
    } catch (UnexpectedValueException) {
    }
    Container::getInstance()->instance(Cipher::class, new Encrypter(random_bytes(32), 'aes-256-cbc'));
    try {
        $codec->migrationFields($frame, 3, $eager);
        throw new RuntimeException('Missing key was ignored by the migration update');
    } catch (DecryptException) {
    } finally {
        Container::getInstance()->instance(Cipher::class, $cipher);
    }
    [$migration, $reuse] = $codec->decodeMigrating($frame);
    $command = $migration['data']['command'];
    $migration['data']['command'] = 'edited';
    check($reuse()['data']['command'] === $command, 'Listener changed the reservation command');
    $cipher->previousKeys([random_bytes(32)]);
    check($reuse() === null, 'Previous keys changed during migration');
    $previous = random_bytes(32);
    $cipher->previousKeys([&$previous]);
    check($codec->decodeMigrating($frame)[1] === null, 'Captured a mutable previous key');
    $cipher->previousKeys([]);
    $custom = new class($cipher->getKey(), 'aes-256-cbc') extends Encrypter {};
    Container::getInstance()->instance(Cipher::class, $custom);
    check($reuse() === null, 'Changed cipher accepted');
    check($codec->decodeMigrating($frame)[1] === null, 'Cached a custom encrypter result');
    check($codec->migrationFields($frame, 3, $eager) === null
        && $custom->decrypt($eager['data']['command']) === str_repeat('secret', 8192),
        'Custom cipher lost the ordinary command');
    Container::getInstance()->instance(Cipher::class, $cipher);
}

$payload['data']['command'] = str_repeat('x', 32 * 1024 * 1024);
try {
    $codec->encode($payload);
    throw new RuntimeException('Oversized command accepted');
} catch (LengthException) {
    // Reject the expanded size before calling Laravel on invalid ciphertext.
}

echo "Encrypted codec size accounting, fallback and authentication passed\n";
