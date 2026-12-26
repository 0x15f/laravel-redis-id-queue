#!/usr/bin/env python3
"""Measure delayed jobs and releases on a disposable loopback Redis with no monitored tags."""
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
import due
import performance as bench

PORT = '16386'
JOBS = 60
SOURCES = {
    'v0.3.0': due.REFERENCES['v0.3.0'],
    'previous': '6358a36a5995474eae5264cb99cc478fe135627799e9c5f3c43337264ff64dc7',
    'candidate': '19d215260c56c0d7658ffc8796a381c3cbbf60da22fae4308f5c8f19328ce85d',
}
CASES = [
    ('horizon-id', False, 100, encrypted, kind, size)
    for kind, size in bench.CASES for encrypted in (False, True)
] + [
    ('horizon-id', False, 1, False, 'mixed', 65536),
    ('horizon-id', False, 1, True, 'mixed', 65536),
    ('horizon-id', True, 1, True, 'catalog', 4096),
    ('horizon-id', True, 100, True, 'catalog', 4096),
    ('redis-id', False, 100, False, 'mixed', 65536),
]


def plan(lazy):
    versions = ('eager', 'window', 'lazy', 'both') if lazy else tuple(SOURCES)
    for i in range(len(versions)):
        for client in ('phpredis', 'predis'):
            for case in CASES:
                if lazy and (case[0] != 'horizon-id' or case[2] != 100 or case[5] != 65536):
                    continue
                for label in versions[i:] + versions[:i]:
                    yield i + 1, client, case, label


def prepare(source, target, label, lazy):
    script, digest = bench.snapshot(source, target)
    if digest != SOURCES[label]:
        raise ValueError('Unexpected source for ' + label)
    subprocess.run(['patch', '--batch', '-p0', '-i', bench.HERE / 'due.patch'], cwd=script.parent, check=True)
    # Keep the original attempt, event sequence, command hash, dashboard, timer
    # and empty-queue checks. Also record actual migration sizes on the worker.
    edits = {
        '$port !== 16419': '$port !== ' + PORT,
        "'compress_encrypted' => true,": """'compress_encrypted' => true,
    'migration_window' => getenv('BENCH_WINDOW') === '1',""",
        "$worker = app('queue.worker');": """$window = $queue->getConfig()['migration_window'] ?? false;
$worker = app('queue.worker');""",
        r'JobsMigrated::class, function ($event) use (&$events) {': """JobsMigrated::class, function ($event) use (&$events, &$moves) {
        $moves[] = count($event->payloads);""",
        'CompressionBenchJob::$attempts = $events = [];': 'CompressionBenchJob::$attempts = $events = $moves = [];',
        '$events = [];\nif ($history)': '$moves = $events = [];\nif ($history)',
        '$drain = measure(': """if ($redis->zcard($key.':delayed') !== ($retry ? 0 : $n)
    || $redis->llen($key) !== ($retry ? $n : 0)) {
    throw new RuntimeException('Unexpected initial queue membership');
}
$drain = measure(""",
        "echo json_encode(compact('mode',": """$attempts = array_sum(CompressionBenchJob::$attempts);
$completed = CompressionBenchJob::$done;
echo json_encode(compact('window', 'moves', 'attempts', 'completed', 'mode',""",
    }
    if lazy:
        edits["'migration_window' => getenv('BENCH_WINDOW') === '1',"] = """'migration_window' => getenv('BENCH_WINDOW') === '1',
    'lazy_events' => getenv('BENCH_LAZY') === '1',"""
        edits['$moves[] = count($event->payloads);'] = """$moves[] = count($event->payloads);
        foreach ($event->payloads as $payload) {
            if ((new ReflectionClass($payload))->isUninitializedLazyObject($payload) !== (getenv('BENCH_LAZY') === '1')) {
                throw new RuntimeException('Unexpected Horizon payload initialization');
            }
        }"""
        edits["echo json_encode(compact('window',"] = """$lazy = $queue->getConfig()['lazy_events'];
echo json_encode(compact('lazy', 'window',"""
    text = script.read_text()
    for old, new in edits.items():
        if text.count(old) != 1:
            raise ValueError('Unexpected fixture near ' + old)
        text = text.replace(old, new)
    script.write_text(text)
    return script


def validate(row, expected):
    repeat, client, case, label = expected
    mode, retry, batch, encrypted, kind, size = case
    horizon = mode == 'horizon-id'
    moves = row['moves']
    if (tuple(row[k] for k in due.FIELDS) != case
            or (row['repeat'], row['transport'], row['variant']) != (repeat, client, label)
            or row['source_sha256'] != SOURCES.get(label, SOURCES['candidate']) or row['codec'] != 'zstd' or row['monitored']
            or row['repository'] != r'IdQueue\DashboardRepository'
            or row['window'] is not (label in ('candidate', 'window', 'both') and horizon)
            or row.get('lazy', False) is not (label in ('lazy', 'both'))
            or row['n'] != JOBS or row['completed'] != JOBS or row['attempts'] != JOBS * (1 + retry)
            or row['compressed'] != (0 if size == 256 else JOBS)
            or sum(moves) != (JOBS if horizon else 0) or any(x < 1 or x > batch for x in moves)
            or (horizon and not retry and batch > 1 and max(moves) <= 1)):
        raise ValueError(f'Unexpected delayed job sample {expected}: {moves}')


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT=PORT, BENCH_DISPOSABLE_REDIS_PORT=PORT, BENCH_REDIS_ID=args.run_id, BENCH_TAGS='0')
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp:
        trees = {'candidate': bench.HERE.parent} if args.lazy_events else {
            'v0.3.0': args.baseline, 'previous': args.previous, 'candidate': bench.HERE.parent}
        copies = {label: prepare(source, Path(tmp) / label, label, args.lazy_events) for label, source in trees.items()}
        with args.raw.open('x') as out:
            for expected in plan(args.lazy_events):
                repeat, client, case, label = expected
                mode, retry, batch, encrypted, kind, size = case
                env.update(REDIS_CLIENT=client, BENCH_DRIVER=mode, BENCH_BATCH=str(batch),
                           BENCH_RETRY=str(int(retry)), BENCH_ENCRYPTED=str(int(encrypted)),
                           BENCH_LAZY=str(int(label in ('lazy', 'both'))),
                           BENCH_WINDOW=str(int(label in ('candidate', 'window', 'both') and mode == 'horizon-id')))
                source = 'candidate' if args.lazy_events else label
                cmd = ['php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                       '-d', f'auto_prepend_file={root}/vendor/autoload.php', copies[source], root, PORT,
                       'zstd', kind, str(size), str(JOBS), str(repeat)]
                result = subprocess.run(cmd, env=env, text=True, capture_output=True)
                if result.returncode or not result.stdout.startswith('{'):
                    raise RuntimeError(result.stdout + result.stderr)
                row = json.loads(result.stdout)
                row.update(variant=label, source_sha256=SOURCES[source])
                validate(row, expected)
                print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
                print(*expected, flush=True)


def summarize(args):
    groups = defaultdict(list)
    with args.raw.open() as raw:
        for expected, row in zip(plan(args.lazy_events), map(json.loads, raw), strict=True):
            validate(row, expected)
            _, client, case, label = expected
            measures = bench.measure(row)
            drain = row['drain']
            measures.update(worker_php_us=drain['php_cpu_us']/JOBS, worker_redis_us=drain['redis']['cpu_us']/JOBS,
                            worker_extra_B=drain['php_extra_bytes'], worker_in_B=drain['redis']['in_bytes']/JOBS,
                            worker_out_B=drain['redis']['out_bytes']/JOBS, moves=len(row['moves']),
                            largest_move=max(row['moves'], default=0))
            groups[(client, *case, label)].append(measures)

    output = []
    for key, samples in groups.items():
        if len(samples) != (4 if args.lazy_events else 3):
            raise ValueError('Missing rotation')
        item = dict(zip(('transport', *due.FIELDS, 'variant'), key, strict=True))
        item.update(jobs=JOBS * len(samples), attempts=JOBS * len(samples) * (1 + item['retry']))
        item.update({k: round(median(s[k] for s in samples), 4) for k in samples[0]})
        output.append(item)
    with args.csv.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(output[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(output)
    print(sum(r['jobs'] for r in output), 'verified jobs and', sum(r['attempts'] for r in output), 'attempts')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--run-id', help='Run ID of a disposable Redis on 127.0.0.1:16386. Clears DB 0 and scripts.')
    parser.add_argument('--lazy-events', action='store_true', help='Compare four window and Horizon event combinations')
    args = parser.parse_args()
    if any((args.horizon, args.baseline, args.previous, args.run_id)):
        if (not args.horizon or (not args.lazy_events and not all((args.baseline, args.previous)))
                or not re.fullmatch('[0-9a-f]{40}', args.run_id or '')):
            parser.error('New measurements require --horizon, --baseline, --previous and --run-id')
        run(args)
    summarize(args)
