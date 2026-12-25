<?php

use IdQueue\Codec;

require_once __DIR__.'/../src/Codec.php';

$checks = 0;
function check(bool $ok, string $message): void
{
    global $checks;
    $checks++;

    if (! $ok) {
        throw new RuntimeException($message);
    }
}

function rejects(callable $operation, string $exception): void
{
    try {
        $operation();
    } catch (Throwable $e) {
        check($e instanceof $exception, $e->getMessage());
        return;
    }

    throw new RuntimeException("Expected $exception");
}

class TrapJob
{
    public function __construct(public string $value) {}

    public function __wakeup(): void
    {
        throw new RuntimeException('Deserialized the command!');
    }
}

$helper = new Redis;
$helper->setOption(Redis::OPT_COMPRESSION, Redis::COMPRESSION_ZSTD);
$helper->setOption(Redis::OPT_COMPRESSION_LEVEL, 3);
$reader = new Codec('none');
$job = ['job' => 'Illuminate\Queue\CallQueuedHandler@call', 'data' => ['command' => serialize(new TrapJob(str_repeat("\xff\0long", 2000)))], 'meta' => [true, 1.23, null, false]];
$raw = serialize($job);

foreach (['none', 'zstd', 'lz4'] as $algorithm) {
    $codec = new Codec($algorithm);
    $frame = $codec->encode($job);
    check(Codec::compression($frame) === $algorithm, 'Wrong codec');
    check($reader->decode($frame) === $job, 'Binary job changed');
    check(substr($frame, 12) === match ($algorithm) {
        'none' => $raw,
        'zstd' => $helper->_compress($raw),
        'lz4' => lz4_compress_raw($raw),
    }, 'Encoded body differs from native output');

    $encrypted = $job;
    $encrypted['data']['command'] = str_repeat('eyJpdiI6', 2000);
    check(Codec::compression($codec->encode($encrypted)) === 'none', 'Encrypted payload compressed');
    check(Codec::compression($codec->encode(['tiny'])) === 'none', 'Below threshold');
    check(Codec::compression($codec->encode([random_bytes(16384)])) === 'none', 'No savings');

    $crc = $frame;
    $crc[8] = $crc[8] ^ "\x80";
    rejects(fn () => $reader->decode($crc), UnexpectedValueException::class);
    rejects(fn () => $reader->decode(substr_replace($frame, pack('N', 33554433), 4, 4)), LengthException::class);
    rejects(fn () => $reader->decode(substr($frame, 0, -1)), UnexpectedValueException::class);
}

$codec = new Codec('zstd', 0);
foreach ([96, 1024, 66000, 4194304] as $n) {
    $input = [str_repeat('z', $n)];
    $frame = $codec->encode($input);
    check(Codec::compression($frame) === 'zstd' && $codec->decode($frame) === $input, 'Zstd size boundary');
    $frame[17] = $frame[17] ^ "\x01";
    if ($n === 4194304) {
        $frame[18] = $frame[18] ^ "\x01";
    }
    rejects(fn () => $codec->decode($frame), UnexpectedValueException::class);
}

rejects(fn () => new Codec('bad'), InvalidArgumentException::class);
rejects(fn () => new Codec('zstd', -1), InvalidArgumentException::class);
rejects(fn () => $reader->encode([new TrapJob('')]), UnexpectedValueException::class);
rejects(fn () => $reader->decode(''), UnexpectedValueException::class);
rejects(fn () => $reader->decode("IQ\x02".str_repeat("\0", 20)), UnexpectedValueException::class);
rejects(fn () => $reader->decode("IQ\x01\xff".str_repeat("\0", 20)), UnexpectedValueException::class);
$object = serialize([new TrapJob('')]);
rejects(fn () => $reader->decode("IQ\x01\x00".pack('NN', strlen($object), crc32($object)).$object), UnexpectedValueException::class);
rejects(fn () => $reader->encode([str_repeat('q', 33554432)]), LengthException::class);
check(! $helper->isConnected(), 'Unexpected Redis connection');
echo "$checks codec checks passed\n";
