#!/usr/bin/env python3
"""Check compact membership limits with encrypted jobs. Live runs clear dedicated loopback Redis."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
push = import_module('push-membership')
fixture = push.fixture
SOURCES = push.SOURCES
# (number of job tags, number of unrelated watched tags)
CASES = [(4, 1), (16, 1), (17, 1), (1, 256), (16, 256), (17, 256)]


def plan():
    for i in range(3):
        for client in ('phpredis', 'predis'):
            for count, watched in CASES:
                for offset in range(3):
                    yield (client, False, f'{count}x{watched}', 'catalog', 4096, True), i + 1, tuple(SOURCES)[(i + offset) % 3]


def prepare(source, target, version):
    script = push.prepare(source, target, version)
    text = script.read_text()
    edits = {
        "    $others = match (getenv('BENCH_TAG_MODE')) {\n"
        "        'unrelated128' => 128, 'unrelated' => 1, default => 0,\n"
        "    };": "    $others = (int) explode('x', getenv('BENCH_TAG_MODE'))[1];",
        'return self::$tagged ? [self::TAG] : [];': 'return self::$labels;',
        'public static bool $tagged': 'public static array $labels;\n    public static bool $tagged',
        '$expectedTags = $tagged ? [CompressionBenchJob::TAG] : [];': """$tag_count = (int) explode('x', getenv('BENCH_TAG_MODE'))[0];
$expectedTags = CompressionBenchJob::$labels = array_map(
    fn ($i) => $i === 1 ? CompressionBenchJob::TAG : "bench:item:$i", range(1, $tag_count)
);""",
        '$indexed = $tags->jobs(CompressionBenchJob::TAG);': """foreach ($expectedTags as $tag) {
    if ($tags->jobs($tag) !== []) {
        throw new RuntimeException('Unexpected per-tag index');
    }
}
$indexed = $tags->jobs(CompressionBenchJob::TAG);""",
        "'set_size', 'enqueue'": "'set_size', 'tag_count', 'enqueue'",
    }
    for marker, code in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Unexpected benchmark hook ' + marker)
        text = text.replace(marker, code)
    script.write_text(text)
    return script


def validate(row, expected):
    case, _, version = expected
    n = fixture.N
    count, size = map(int, case[2].split('x'))
    inline = version == 'candidate' and count <= 16
    targeted = not inline and version != 'v0.3.0' and size >= 256
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True,
                     packed_metadata=version != 'v0.3.0', extra_scripts=n if targeted else 0)
    # A separate targeted lookup also runs SCARD and one SISMEMBER per position.
    probes = {'v0.3.0': 0, 'previous': 4, 'candidate': n}[version]
    calls = (0 if inline or targeted else n, probes + (n if targeted else 0), count*n if inline or targeted else 0)
    if (row['set_size'] != size or row['tag_count'] != count
            or (row['smembers'], row['scard'], row['sismember']) != calls):
        raise ValueError(f'Unexpected tag counts for {expected}')


if __name__ == '__main__':
    read_metrics = push.read_metrics
    fixture.main(sys.modules[__name__])
