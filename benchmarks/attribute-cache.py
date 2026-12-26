#!/usr/bin/env python3
"""Measure warm heap growth when workers rotate through 257 job classes."""
import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

sys.dont_write_bytecode = True
import counters
import performance

# Compile all probe classes before measuring so the PHP class table is
# already populated. Use a separate PHP process for each package version.
HEADER = r"""<?php
use IdQueue\IdQueue;
use Illuminate\Queue\Attributes\Tries;
use Illuminate\Queue\Attributes\Timeout;

$loader = require $argv[1].'/vendor/autoload.php';
$loader->addPsr4('IdQueue\\', $argv[2].'/src/');
"""
PROBE = r"""
$driver = (new ReflectionClass(IdQueue::class))->newInstanceWithoutConstructor();
$get = new ReflectionMethod(IdQueue::class, 'getAttributeValue');
$read = static function (int $i) use ($driver, $get) {
    $class = 'AttributeProbe'.$i;
    $job = new $class;
    $weak = WeakReference::create($job);
    if ($get->invoke($driver, $job, Tries::class, 'tries') !== $i + 1 ||
        $get->invoke($driver, $job, Timeout::class, 'timeout') !== 12 ||
        $get->invoke($driver, $job, 'NoSuchSetting', 'missing', -1) !== -1) {
        throw new RuntimeException("Wrong job settings for $i");
    }
    unset($job);
    if ($weak->get()) {
        throw new RuntimeException("Job retained");
    }
};

// Prime every class, then finish with one entry after two more rotations.
for ($i = 0; $i < 257; $i++) {
    $read($i);
}
for ($i = 0; $i < 256; $i++) {
    $read($i);
}
$base = memory_get_usage();
for ($i = 0; $i < 256; $i++) {
    $read($i);
    if (in_array($i, [126, 127, 254, 255], true)) {
        $size = memory_get_usage() - $base;
        printf("%s,%d,%d\n", $argv[3], $i + 1, $size);
    }
}
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--horizon', required=True, type=Path)
    parser.add_argument('--previous', required=True, type=Path)
    args = parser.parse_args()
    classes = ''.join(f'#[Tries({i + 1})] #[Timeout(12)] class AttributeProbe{i} {{}}\n' for i in range(257))
    with tempfile.TemporaryDirectory() as folder:
        script = Path(folder) / 'probe.php'
        script.write_text(HEADER + classes + PROBE)
        print('version,new_classes,heap_delta_B', flush=True)
        for version, root in [('previous', args.previous), ('current', performance.HERE.parent)]:
            if performance.fingerprint(root) != counters.ATTRIBUTES[version]:
                raise ValueError('Unexpected source for ' + version)
            subprocess.run(['php', '-d', 'opcache.enable_cli=0', script, args.horizon, root, version], check=True)


if __name__ == '__main__':
    main()
