<?php

use IdQueue\Codec;

require_once __DIR__.'/../src/Codec.php';

function expectUnavailable(string $codec): void
{
    try {
        Codec::assertAvailable(['none', $codec]);
    } catch (RuntimeException $e) {
        if (str_contains($e->getMessage(), "[$codec]") && $e->getPrevious() !== null) {
            return;
        }

        throw $e;
    }

    throw new RuntimeException("Expected the probe to reject [$codec].");
}

Codec::assertAvailable([]);
Codec::assertAvailable(['none']);

foreach ([['bogus'], [true], ['lz4' => true]] as $invalid) {
    try {
        Codec::assertAvailable($invalid);
    } catch (InvalidArgumentException) {
        continue;
    }

    throw new RuntimeException('Invalid required_codecs configuration accepted.');
}

switch ($argv[1] ?? 'installed') {
    case 'installed':
        Codec::assertAvailable(['zstd', 'lz4']);
        break;
    case 'missing':
        // Run with php -n to simulate a host without the native extensions.
        expectUnavailable('zstd');
        expectUnavailable('lz4');
        break;
    case 'decoder':
        // Run with php -d disable_functions=lz4_uncompress_raw.
        Codec::assertAvailable(['zstd']);
        expectUnavailable('lz4');
        break;
    case 'broken':
        // Both methods exist and accept calls. The driver must actually test them.
        if (class_exists(Redis::class)) {
            throw new RuntimeException('Run the broken helper check with php -n.');
        }

        class Redis
        {
            public const COMPRESSION_ZSTD = 2, OPT_COMPRESSION = 7, OPT_COMPRESSION_LEVEL = 9;

            public function setOption(int $key, int $value): bool
            {
                return true;
            }

            public function _compress(string $bytes): string
            {
                return $bytes;
            }

            public function _uncompress(string $bytes): string
            {
                return $bytes;
            }
        }

        expectUnavailable('zstd');
        break;
    default:
        throw new InvalidArgumentException('Unknown probe scenario.');
}

echo "Required codec checks passed\n";
