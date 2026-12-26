#!/usr/bin/env python3
"""Measure warm immediate and delayed dispatch. Live runs clear the isolated Redis on 16386."""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import counters
import performance

PORT = '16386'
N = 60
SOURCES = {
    'v0.3.0': counters.SOURCES['v0.3.0'],
    'previous': '19d215260c56c0d7658ffc8796a381c3cbbf60da22fae4308f5c8f19328ce85d',
    'candidate': 'b3d19951b6b32bf27beea3e07047b66925b8c0ef2bbc99afbf258036b4a02094',
}
SOURCES['tuned'] = SOURCES['candidate']
FIELDS = ('transport', 'delayed', 'tags', 'kind', 'size', 'encrypted')
CASES = [
    (True, 'unmonitored', 'catalog', 256),
    (True, 'tagless', 'catalog', 4096),
    (True, 'monitored', 'catalog', 4096),
    (True, 'tagless', 'catalog', 65536),
    (True, 'unmonitored', 'mixed', 65536),
    (False, 'unmonitored', 'catalog', 256),
    (False, 'tagless', 'catalog', 4096),
    (False, 'unmonitored', 'mixed', 65536),
]


def plan():
    for i in range(4):
        for client in ('phpredis', 'predis'):
            for case in CASES:
                for encrypted in (False, True):
                    for offset in (0, 1, 3, 2):
                        yield (client, *case, encrypted), i + 1, tuple(SOURCES)[(i + offset) % 4]


def prepare(source, target, version, *, fingerprints=SOURCES):
    # Reuse the inline push test's queue, history, command, tag and memory checks.
    script, _ = counters.prepare(source, target, version, counters.INLINE_PUSH, fingerprints=fingerprints)
    edits = {
        # Equal scores in the delayed sorted set are ordered by random member.
        # Check every job index exactly once. Only immediate jobs are FIFO.
        'public static int $done = 0;': '''public static int $done = 0;
    public static array $seen = [];
    public static bool $fifo;''',
        'if ($this->idx !== self::$done ||': '''if ((self::$fifo && $this->idx !== self::$done) || isset(self::$seen[$this->idx]) ||''',
        'self::$done++;': 'self::$seen[$this->idx] = true; self::$done++;',
        'if (CompressionBenchJob::$done !== $count': '''if (array_diff(range(0, $count - 1), array_keys(CompressionBenchJob::$seen))
        || CompressionBenchJob::$done !== $count''',
        "'compress_encrypted' => true,": """'compress_encrypted' => true,
    'lazy_events' => getenv('BENCH_TUNED') === '1',
    'lazy_dispatch' => getenv('BENCH_TUNED') === '1',
    'sparse_attempts' => getenv('BENCH_TUNED') === '1',
    'migration_window' => getenv('BENCH_TUNED') === '1',""",
        '$push = function (int $count) use ($jobs, $queue, &$ids) {': r"""$delayed = getenv('BENCH_DELAY') === '1';
CompressionBenchJob::$fifo = ! $delayed;
$events = [];
$app['events']->listen(\Laravel\Horizon\Events\JobsMigrated::class, function ($event) use (&$events) {
    foreach ($event->payloads as $job) {
        $events[$job->id()] = ($events[$job->id()] ?? '').'M';
    }
});
$app['events']->listen(\Laravel\Horizon\Events\JobReserved::class, function ($event) use (&$events) {
    $id = $event->payload->id();
    $events[$id] = ($events[$id] ?? '').'R'.$event->payload->decoded['attempts'];
});
$push = function (int $count, bool $inspect = false) use ($jobs, $queue, &$ids, $delayed) {""",
        '$ids[] = $queue->push($jobs[$i]);':
            '$ids[] = $delayed && ! $inspect ? $queue->later(0, $jobs[$i]) : $queue->push($jobs[$i]);',
        '$push($n);': '$push($n, true);',
        'CompressionBenchJob::$done = 0;': 'CompressionBenchJob::$done = 0; CompressionBenchJob::$seen = $events = [];',
        "sample($client, 'queued');": """sample($client, 'queued');
if ($redis->zcard($key.':delayed') !== ($delayed ? $n : 0)
    || $redis->llen($key) !== ($delayed ? 0 : $n)
    || $redis->llen($key.':notify') !== ($delayed ? 0 : $n)) {
    throw new RuntimeException('Unexpected queue state');
}
foreach ($redis->hvals($key.':bodies') as $frame) {
    $stored = (new Codec('none'))->decode($frame);
    if ($stored['delay'] !== ($delayed ? 0 : null)
        || app('redis')->connection('horizon')->hget($stored['id'], 'payload') !== $frame) {
        throw new RuntimeException('Different scheduled payloads');
    }
}
unset($frame, $stored);""",
        '$verify($n);': """$verify($n);
foreach ($ids as $id) {
    if (($events[$id] ?? null) !== ($delayed ? 'MR1' : 'R1')) {
        throw new RuntimeException('Incorrect migration or reservation');
    }
}
$completed = CompressionBenchJob::$done;
$lazy = method_exists($queue, 'usesLazyDispatch') && $queue->usesLazyDispatch();""",
        "echo json_encode(compact('mode',": "echo json_encode(compact('delayed', 'completed', 'lazy', 'mode',",
    }
    text = script.read_text()
    for marker, replacement in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Missing or ambiguous hook: ' + marker)
        text = text.replace(marker, replacement)
    script.write_text(text)
    return script


def validate(row, expected, *, fingerprints=SOURCES, previous_delayed=False, packed_metadata=False,
             extra_scripts=0, inline_metrics=None, compact_defaults=False):
    case, repeat, version = expected
    client, delayed, tags, kind, size, encrypted = case
    baseline, tuned = version == 'v0.3.0', version == 'tuned'
    if inline_metrics is None:
        inline_metrics = tuned
    combined = not baseline and (not delayed or version != 'previous' or previous_delayed)
    calls = (N if combined else 2 * N) + extra_scripts
    scripts = (0, calls) if baseline and client == 'predis' else (calls, 0)
    if (tuple(row[k] for k in FIELDS) != case or row['version'] != version or row['repeat'] != repeat
            or row['source_sha256'] != fingerprints[version] or row['codec'] != 'zstd'
            or row['n'] != N or row['completed'] != N or row['repository'] != r'IdQueue\DashboardRepository'
            or row['tagged'] != (tags != 'tagless') or row['monitored'] != (tags == 'monitored')
            or row['monitored_jobs'] != (N if tags == 'monitored' else 0)
            or row['inline_push'] == baseline or row['lazy'] != tuned or row['inline_metrics'] != inline_metrics
            or row['job_throughput'] != N or row['queue_throughput'] != N
            or row['compressed'] != (0 if size == 256 else N)
            or (row['enqueue_evalsha'], row['enqueue_eval']) != scripts):
        raise ValueError(f'Unexpected sample {expected}: { {k:v for k,v in row.items() if type(v) in (int,bool,str)} }')
    variant = 'current-defaults' if compact_defaults else ('current-both' if tuned or packed_metadata else version)
    counters.check_frames(dict(row, version=variant), True, True)
    before, queued, retained = row['memory']
    index = counters.KEY + (':delayed' if delayed else '')
    if ([before[0], queued[0], retained[0]] != ['before', 'queued', 'retained']
            or index not in queued[1] or index in retained[1] or 'record' not in retained[1]
            or any(sum((x[1] or {}).values()) != x[2] for x in row['memory'])):
        raise ValueError('Unexpected queued or retained memory')


def run(args, *, suite=None):
    suite = suite or sys.modules[__name__]
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT=PORT, BENCH_DISPOSABLE_REDIS_PORT=PORT, BENCH_REDIS_ID=args.run_id)
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp:
        trees = {'v0.3.0': args.baseline, 'previous': args.previous, 'candidate': performance.HERE.parent}
        scripts = {v: suite.prepare(source, Path(tmp) / v, v) for v, source in trees.items()}
        scripts['tuned'] = scripts['candidate']
        with args.raw.open('x') as out:
            for expected in suite.plan():
                case, repeat, version = expected
                client, delayed, tags, kind, size, encrypted = case
                tuned = str(int(version == 'tuned'))
                env.update(REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)), BENCH_TAG_MODE=tags,
                           BENCH_JOB_TAGGED=str(int(tags != 'tagless')), BENCH_TAGS=str(int(tags == 'monitored')),
                           BENCH_DELAY=str(int(delayed)), BENCH_INLINE_PUSH=str(int(version != 'v0.3.0')),
                           BENCH_TUNED=tuned, BENCH_INLINE=tuned, BENCH_COMPACT=tuned, BENCH_PACKED=tuned, BENCH_TRIM=tuned)
                cmd = ['php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                       '-d', f'auto_prepend_file={root}/vendor/autoload.php', scripts[version], root, PORT,
                       'zstd', kind, str(size), str(N), str(repeat)]
                result = subprocess.run(cmd, env=env, text=True, capture_output=True)
                if result.returncode or not result.stdout.startswith('{'):
                    raise RuntimeError(result.stdout + result.stderr)
                row = json.loads(result.stdout)
                row.update(version=version, tags=tags, source_sha256=suite.SOURCES[version],
                           memory=[json.loads(line) for line in result.stderr.splitlines()])
                suite.validate(row, expected)
                print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
                print(*expected, flush=True)


def summarize(args, *, suite=None):
    suite = suite or sys.modules[__name__]
    groups = defaultdict(list)
    with args.raw.open() as raw:
        for expected, row in zip(suite.plan(), map(json.loads, raw), strict=True):
            suite.validate(row, expected)
            case, _, version = expected
            m = performance.measure(row)
            before, queued, retained = row['memory']
            a = row['enqueue']
            m.update(suite.read_metrics(row))
            m.update(enqueue_php_us=a['php_cpu_us']/N, enqueue_redis_us=a['redis']['cpu_us']/N,
                     enqueue_extra_B=a['php_extra_bytes'], worker_extra_B=row['drain']['php_extra_bytes'],
                     scripts=(row['enqueue_evalsha'] + row['enqueue_eval'])/N,
                     queued_B=(queued[2]-before[2])/N, retained_B=(retained[2]-before[2])/N)
            groups[(*case, version)].append(m)
    output = []
    for key, samples in groups.items():
        item = dict(zip((*FIELDS, 'version'), key, strict=True))
        item.update(jobs=N * len(samples))
        item.update({k: round(median(s[k] for s in samples), 4) for k in samples[0]})
        output.append(item)
    with args.csv.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(output[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(output)
    print(sum(r['jobs'] for r in output), 'verified jobs in', len(output), 'groups')


def read_metrics(row):
    return {}


def main(suite=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--run-id', help='Disposable Redis run ID on 127.0.0.1:16386. Clears DB 0 and scripts.')
    args = parser.parse_args()
    if any((args.horizon, args.baseline, args.previous, args.run_id)):
        if not (args.horizon and args.baseline and args.previous and re.fullmatch('[0-9a-f]{40}', args.run_id or '')):
            parser.error('New measurements require --horizon, --baseline, --previous and --run-id')
        run(args, suite=suite)
    summarize(args, suite=suite)


if __name__ == '__main__':
    main()
