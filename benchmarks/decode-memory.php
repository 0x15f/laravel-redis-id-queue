<?php

declare(strict_types=1);

use IdQueue\Codec;

// Measure only the extra heap needed while reading a single plain frame.
require ($argv[1] ?? dirname(__DIR__)).'/src/Codec.php';
require __DIR__.'/Fixtures.php';

echo "codec,field_bytes,frame_bytes,frame_sha256,decode_peak_B\n";
foreach (['none', 'zstd', 'lz4'] as $name) {
    $codec = new Codec($name, 0);
    foreach ([4096, 65536, 1048576, 4194304] as $size) {
        $data = ['data' => ['command' => 'O:'.Fixtures::make('mixed', $size, 1)]];
        $frame = $codec->encode($data);
        if (Codec::compression($frame) !== $name || $codec->decode($frame) !== $data) {
            throw new RuntimeException('Wrong frame or failed warm-up');
        }
        $peaks = [];
        for ($repeat = 0; $repeat < 7; $repeat++) {
            memory_reset_peak_usage();
            $start = memory_get_usage();
            $decoded = $codec->decode($frame);
            $peaks[] = memory_get_peak_usage() - $start;
            if ($decoded !== $data) {
                throw new RuntimeException('Decoded bytes changed');
            }
            unset($decoded);
        }
        sort($peaks);
        printf("%s,%d,%d,%s,%d\n", $name, $size, strlen($frame), hash('sha256', $frame), $peaks[3]);
    }
}
