#!/usr/bin/env python3
"""Measure populated Horizon monitoring sets. Live runs clear dedicated loopback Redis."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
tags = import_module('push-tags')
fixture = tags.fixture
SOURCES = {
    'v0.3.0': tags.SOURCES['v0.3.0'],
    'previous': tags.SOURCES['candidate'],  # f29af42
    'candidate': 'a53246768fd41d273f4170e1513a0565fa592a7326d600531a1e221e739f5dce',
}
CASES = [
    (False, 'unrelated', 'catalog', 4096),
    (False, 'unrelated128', 'catalog', 4096),
    (True, 'monitored', 'catalog', 4096),
    *tags.CASES,
]


def plan():
    return tags.plan(CASES)


def prepare(source, target, version):
    script = tags.prepare(source, target, version, fingerprints=SOURCES)
    text = script.read_text()
    edits = {
        '    if ($monitored) {': """    $others = match (getenv('BENCH_TAG_MODE')) {
        'unrelated128' => 128, 'unrelated' => 1, default => 0,
    };
    if ($others) {
        $client->sadd('bench:horizon:monitoring', ...array_map(fn ($i) => 'bench:other:'.$i, range(1, $others)));
    }
    if ($monitored) {""",
        "sample($client, 'queued');": """sample($client, 'queued');
$set_size = $client->scard('bench:horizon:monitoring');
$indexed = $tags->jobs(CompressionBenchJob::TAG);
$expectedIndex = $monitored ? $ids : [];
sort($indexed, SORT_STRING);
sort($expectedIndex, SORT_STRING);
if ($indexed !== $expectedIndex) {
    throw new RuntimeException('Incorrect per-tag index before drain');
}""",
        "'sismember', 'enqueue'": "'sismember', 'set_size', 'enqueue'",
    }
    for marker, code in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Unexpected benchmark hook ' + marker)
        text = text.replace(marker, code)
    script.write_text(text)
    return script


def validate(row, expected):
    case, _, version = expected
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True,
                     packed_metadata=version != 'v0.3.0')
    mode = case[2]
    size = {'monitored': 1, 'unrelated': 1, 'unrelated128': 128}.get(mode, 0)
    calls = (0, 0, 0)
    if mode != 'tagless':
        if version == 'candidate':
            calls = (0, fixture.N, fixture.N if size else 0)
        elif version == 'previous':
            # The previous script probed four times after 65 warm-up pushes on a populated set.
            calls = (fixture.N, 4, 0) if size else (0, fixture.N, 0)
        else:
            calls = (fixture.N, 0, 0)
    if row['set_size'] != size or (row['smembers'], row['scard'], row['sismember']) != calls:
        raise ValueError(f'Unexpected set size or monitoring calls for {expected}')


def read_metrics(row):
    return dict(tags.read_metrics(row), sismember=row['sismember']/fixture.N)


if __name__ == '__main__':
    fixture.main(sys.modules[__name__])
