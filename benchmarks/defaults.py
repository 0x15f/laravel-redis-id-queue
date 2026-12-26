#!/usr/bin/env python3
"""Compare IQ5 to IQ4 and v0.3.0. Live runs clear the isolated Redis on 16386."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
ack = import_module('inline-ack')
fixture = ack.fixture
plan = ack.plan
SOURCES = {
    'v0.3.0': ack.SOURCES['v0.3.0'],
    'previous': ack.SOURCES['candidate'],  # bb40a01
    'candidate': 'b7f92bc2bcf80c10a6c2f97fd591807b1f3c20827ca8b566778df6f45a3aa8ee',
}


def prepare(source, target, version):
    script = ack.push.tags.prepare(source, target, version, fingerprints=SOURCES)
    text = script.read_text()
    inline = str(version != 'v0.3.0').lower()
    defaults = str(version == 'candidate').lower()
    edits = {
        "config(['id-queue.inline_metrics' => getenv('BENCH_INLINE') === '1']);":
            f"config(['id-queue.inline_metrics' => {inline}, 'id-queue.inline_ack' => {inline}]);",
        "'compress_encrypted' => true,": f"'compress_encrypted' => true, 'compact_defaults' => {defaults},",
        "$inline_push = config('id-queue.inline_push');": """$inline_ack = config('id-queue.inline_ack');
$compact_defaults = $queue->getConfig()['compact_defaults'];
$inline_push = config('id-queue.inline_push');""",
        "'inline_push', 'smembers'": """'inline_ack', 'compact_defaults', 'queued_frame_bytes',
    'queued_frames', 'queued_modes', 'inline_push', 'smembers'""",
        "sample($client, 'queued');": """sample($client, 'queued');
$indexed = $tags->jobs(CompressionBenchJob::TAG);
$expectedIndex = $monitored ? $ids : [];
sort($indexed, SORT_STRING);
sort($expectedIndex, SORT_STRING);
if ($indexed !== $expectedIndex) {
    throw new RuntimeException('Incorrect per-tag index before drain');
}
$queued_frame_bytes = 0;
$queued_frames = $queued_modes = [];""",
        # The original untimed inspection always pushes immediately. Count
        # the measured frames separately so later(0) cannot hide a fallback.
        "$stored = (new Codec('none'))->decode($frame);": """$stored = (new Codec('none'))->decode($frame);
    $queued_frame_bytes += strlen($frame);
    $versionByte = ord($frame[2]);
    $queued_frames[$versionByte] = ($queued_frames[$versionByte] ?? 0) + 1;
    if ($versionByte === 4 || $versionByte === 5) {
        $modeByte = ord($frame[12]);
        $queued_modes[$modeByte] = ($queued_modes[$modeByte] ?? 0) + 1;
    }""",
        '$verify($n);': """$verify($n);
foreach ([':reserved', ':notify', ':delayed'] as $suffix) {
    if ($redis->exists($key.$suffix)) {
        throw new RuntimeException("Unexpected remaining queue state: $suffix");
    }
}""",
    }
    if version == 'candidate':
        edits['if ($frame === 4)'] = 'if ($frame === 5)'
        text = text.replace('iq4_modes', 'iq5_modes')
    for marker, code in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Unexpected benchmark hook ' + marker)
        text = text.replace(marker, code)
    script.write_text(text)
    return script


def validate(row, expected):
    case, _, version = expected
    client, delayed, tags, _, _, _ = case
    inline = version != 'v0.3.0'
    defaults = version == 'candidate'
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True,
                     packed_metadata=inline, inline_metrics=inline, compact_defaults=defaults)
    n = fixture.N
    if (row['inline_ack'] is not inline or row['compact_defaults'] is not defaults
            or row['queued_frames'] != row['frames'] or row['queued_frame_bytes'] <= 12 * n
            or row['queued_modes'] != row['iq5_modes' if defaults else 'iq4_modes']):
        raise ValueError(f'Unexpected settings or measured queue frames for {expected}')

    watched = tags == 'monitored'
    tagged = tags != 'tagless'
    calls = (n if not inline and tagged else 0, n if inline and tagged else 0, n if inline and watched else 0)
    if (row['smembers'], row['scard'], row['sismember']) != calls:
        raise ValueError(f'Unexpected monitoring reads during enqueue for {expected}')

    scripts = 3 * n + 2 * int(delayed) if inline else (6 + int(watched)) * n + int(delayed)
    expected_calls = (0, scripts) if not inline and client == 'predis' else (scripts, 0)
    if (row['drain_evalsha'], row['drain_eval']) != expected_calls:
        raise ValueError(f'Unexpected worker scripts for {expected}')


def read_metrics(row):
    return dict(ack.read_metrics(row), frame_bytes=row['queued_frame_bytes'] / fixture.N)


if __name__ == '__main__':
    fixture.main(sys.modules[__name__])
