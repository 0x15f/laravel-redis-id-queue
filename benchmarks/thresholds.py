#!/usr/bin/env python3
"""Isolate Zstd threshold changes on short unmonitored Horizon jobs."""
import argparse
import csv
import itertools
import json
import os
import subprocess
import sys
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance as bench

bench.PORT = '16433'
SOURCE = '565279d09457649024e385e6c466db27f8c90702328ed98816f429c6c5657d36'
THRESHOLDS = (1024, 512, 0)
CASES = tuple(itertools.product(('phpredis', 'predis'), (False, True), (0, 64, 256, 512)))


def schedule():
    for rep, order in enumerate(itertools.permutations(THRESHOLDS), 1):
        for case in CASES:
            for threshold in order:
                yield rep, case, threshold


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT=bench.PORT, BENCH_DISPOSABLE_REDIS_PORT=bench.PORT, BENCH_TAGS='0')
    root = args.horizon.resolve()
    if args.cpu not in os.sched_getaffinity(0) or args.jobs < 5:
        raise ValueError('Use an available CPU and at least 5 jobs per batch')
    with TemporaryDirectory() as tmp, args.raw.open('x') as out, bench.disposable_redis(args.cpu) as run_id:
        script, digest = bench.snapshot(args.source, Path(tmp) / 'driver')
        if digest != SOURCE:
            raise ValueError('Use the source from 7f55613')
        code = script.read_text()
        for old, new in [
            ("'threshold' => 1024", "'threshold' => (int) getenv('BENCH_THRESHOLD')"),
            ("$port !== 16385", "$port !== 16433"),
            ("$compressed = 0;", "$frame_bytes = $compressed = 0;"),
            ("$actual = Codec::compression($bytes);", "$frame_bytes += strlen($bytes);\n    $actual = Codec::compression($bytes);"),
            ("echo json_encode(compact('mode',", "$threshold = $queue->getConfig()['threshold'];\necho json_encode(compact('frame_bytes', 'threshold', 'mode',"),
        ]:
            if code.count(old) != 1:
                raise RuntimeError('Unexpected harness at '+old)
            code = code.replace(old, new)
        script.write_text(code)
        for rep, (client, encrypted, size), threshold in schedule():
            env.update(BENCH_REDIS_ID=run_id, REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)),
                       BENCH_THRESHOLD=str(threshold))
            cmd = ['taskset', '-c', str(args.cpu), 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, bench.PORT, 'zstd',
                   'catalog', str(size), str(args.jobs), str(rep)]
            row = json.loads(subprocess.check_output(cmd, env=env, text=True))
            if row['threshold'] != threshold:
                raise RuntimeError('Wrong threshold selected')
            row.update(source_sha256=digest, cpu=args.cpu)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(rep, client, encrypted, size, threshold, flush=True)


def summarize(args):
    groups = {}
    setups = set()
    with args.raw.open() as f:
        for expected, row in zip(schedule(), map(json.loads, f), strict=True):
            case = row['transport'], row['encrypted'], row['size']
            if ((row['repeat'], case, row['threshold']) != expected or row['source_sha256'] != SOURCE
                    or row['monitored'] or row['codec'] != 'zstd' or row['kind'] != 'catalog'):
                raise ValueError('Unexpected benchmark settings')
            setups.add((row['cpu'], row['n']))
            sample = bench.measure(row)
            sample.update(frame_B=row['frame_bytes']/row['n'])
            groups.setdefault(case, {}).setdefault(row['threshold'], []).append(sample)
    if len(setups) != 1:
        raise ValueError('Mixed batch sizes or CPUs')
    rows = []
    for (client, encrypted, size), group in groups.items():
        for threshold, samples in group.items():
            result = dict(transport=client, encrypted=encrypted, size=size, threshold=threshold)
            for k in ('accepted_pct', 'frame_B', 'resp_B', 'jobs_s', 'php_us', 'redis_us', 'full_cpu_us',
                      'read_php_us', 'php_extra_B', 'redis_queued_B', 'redis_retained_B'):
                result[k] = round(median(x[k] for x in samples), 3)
                if k == 'accepted_pct':
                    continue
                ratios = [100 * (a[k]/b[k] - 1) for a, b in zip(samples, group[1024]) if b[k] > 0]
                result[k+'_pct'] = round(median(ratios), 3) if len(ratios) == len(samples) else None
            rows.append(result)
    with args.csv.open('x') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    print(len(rows)*6*next(iter(setups))[1], 'verified jobs')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--source', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--cpu', type=int, default=1)
    parser.add_argument('--jobs', type=int, default=100)
    args = parser.parse_args()
    if args.horizon:
        if args.source is None:
            parser.error('Specify --source with --horizon')
        run(args)
    summarize(args)
