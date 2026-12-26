#!/usr/bin/env python3
"""Measure warm acknowledgements. Live runs clear the isolated Redis on 16386.

Pass --separate-metrics on both capture and replay for the smaller control run.
"""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
push = import_module('push-membership')
fixture = push.fixture
SOURCES = {
    'v0.3.0': push.SOURCES['v0.3.0'],
    'previous': push.SOURCES['candidate'],  # caad0a5
    'candidate': '8132b31ecbd45405a9f8c6b1ba9d7ff60c78ae3c175c32f170ce4c97678ce449',
}
SEPARATE_METRICS = False


def plan():
    # The main matrix has all six orders, except three rotations at 64 KiB.
    # Repeat the 4 KiB empty-set case separately with the normal metrics listener.
    for expected in push.tags.plan():
        case, repeat, _ = expected
        if not SEPARATE_METRICS or (case[1:5] == (False, 'unmonitored', 'catalog', 4096) and repeat <= 3):
            yield expected


def prepare(source, target, version):
    script = push.tags.prepare(source, target, version, fingerprints=SOURCES)
    text = script.read_text()
    metrics = version != 'v0.3.0' and not SEPARATE_METRICS
    edits = {
        "config(['id-queue.inline_metrics' => getenv('BENCH_INLINE') === '1']);":
            "config(['id-queue.inline_metrics' => " + str(metrics).lower()
            + ", 'id-queue.inline_ack' => " + str(version == 'candidate').lower() + "]);",
        "$inline_push = config('id-queue.inline_push');": """$inline_ack = config('id-queue.inline_ack');
$inline_push = config('id-queue.inline_push');""",
        "'inline_push', 'smembers'": "'inline_ack', 'inline_push', 'smembers'",
        "sample($client, 'queued');": """sample($client, 'queued');
$indexed = $tags->jobs(CompressionBenchJob::TAG);
$expectedIndex = $monitored ? $ids : [];
sort($indexed, SORT_STRING);
sort($expectedIndex, SORT_STRING);
if ($indexed !== $expectedIndex) {
    throw new RuntimeException('Incorrect per-tag index before drain');
}""",
        '$verify($n);': """$verify($n);
foreach ([':reserved', ':notify', ':delayed'] as $suffix) {
    if ($redis->exists($key.$suffix)) {
        throw new RuntimeException("Unexpected remaining queue state: $suffix");
    }
}""",
    }
    for marker, code in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Unexpected benchmark hook ' + marker)
        text = text.replace(marker, code)
    script.write_text(text)
    return script


def validate(row, expected):
    case, _, version = expected
    client, delayed, tags, _, _, _ = case
    baseline = version == 'v0.3.0'
    metrics = not baseline and not SEPARATE_METRICS
    combined = version == 'candidate'
    if row['inline_metrics'] is not metrics or row['inline_ack'] is not combined:
        raise ValueError(f'Unexpected completion settings for {expected}')

    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True,
                     packed_metadata=not baseline, inline_metrics=metrics)
    n = fixture.N
    watched = tags == 'monitored'
    tagged = tags != 'tagless'
    calls = (n if baseline and tagged else 0, n if not baseline and tagged else 0,
             n if not baseline and watched else 0)
    if (row['smembers'], row['scard'], row['sismember']) != calls:
        raise ValueError(f'Unexpected monitoring reads during enqueue for {expected}')

    # A warm worker polls, records the reservation, acknowledges, completes
    # and updates metrics. Each combined step removes one request per job.
    # A delayed batch adds one migration update and a separate first reservation
    # on modern builds. v0.3.0 already reserves separately on every job.
    if baseline:
        scripts = (6 + int(watched)) * n + int(delayed)
    else:
        scripts = (5 - int(metrics) - int(combined)) * n + 2 * int(delayed)
    expected_calls = (0, scripts) if baseline and client == 'predis' else (scripts, 0)
    actual = row['drain_evalsha'], row['drain_eval']
    if actual != expected_calls:
        raise ValueError(f'Unexpected drain (EVALSHA, EVAL) for {expected}: {actual}, expected {expected_calls}')


def read_metrics(row):
    return dict(push.read_metrics(row),
                worker_redis_us=row['drain']['redis']['cpu_us'] / fixture.N,
                worker_scripts=(row['drain_evalsha'] + row['drain_eval']) / fixture.N)


if __name__ == '__main__':
    if '--separate-metrics' in sys.argv:
        sys.argv.remove('--separate-metrics')
        SEPARATE_METRICS = True
    fixture.main(sys.modules[__name__])
