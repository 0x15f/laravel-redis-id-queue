#!/usr/bin/env python3
"""Compare encrypted Horizon jobs in v0.3.0, the candidate default and IQ3."""
import argparse
import csv
import json
import os
import subprocess
import sys
from collections import defaultdict
from itertools import permutations
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance as bench

HERE = Path(__file__).resolve().parent
BASELINE = '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989'
VARIANTS = ('v0.3.0', 'default', 'packed')
CASES = (*bench.CASES, ('binary', 65536))
JOBS = 150


def plan():
    for repeat, order in enumerate(permutations(VARIANTS), 1):
        for client in ('phpredis', 'predis'):
            for kind, size in CASES:
                for variant in order:
                    yield repeat, client, kind, size, variant


def validate(row, expected):
    actual = tuple(row[k] for k in ('repeat', 'transport', 'kind', 'size', 'variant'))
    packed = row['variant'] == 'packed'
    compressed = row['kind'] != 'binary' and row['size'] != 256
    if (actual != expected or row['n'] != JOBS or row['codec'] != 'zstd' or row['monitored']
            or not row['encrypted'] or row['compressed'] != (JOBS if compressed else 0)
            or row['version'] != (3 if packed else 2 if compressed else 1) or row['frame_bytes'] <= 0):
        raise ValueError(f'Unexpected benchmark result for {expected}')


def run(args):
    bench.PORT = '16431'
    if args.cpu not in os.sched_getaffinity(0):
        raise ValueError('Select an available logical CPU')
    if (args.baseline / 'VERSION').read_text().strip() != '0.3.0' or bench.fingerprint(args.baseline) != BASELINE:
        raise ValueError('Use a clean v0.3.0 checkout')
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'ID_QUEUE_', 'BENCH_'))}
    env.update(REDIS_PORT=bench.PORT, BENCH_DISPOSABLE_REDIS_PORT=bench.PORT, BENCH_TAGS='0', BENCH_ENCRYPTED='1')
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp, bench.disposable_redis(args.cpu) as run_id, args.samples.open('x') as out:
        copies = []
        for name, source in [('v0.3.0', args.baseline), ('candidate', bench.HERE.parent)]:
            script, digest = bench.snapshot(source, Path(tmp) / name)
            if digest != bench.fingerprint(source):
                raise RuntimeError('Source changed during snapshot')
            subprocess.run(['patch', '--batch', '-p0', '-i', HERE / 'packed.patch'], cwd=script.parent, check=True)
            copies.append((script, digest))
        for case in plan():
            repeat, client, kind, size, variant = case
            script, digest = copies[0 if variant == 'v0.3.0' else 1]
            env.update(BENCH_REDIS_ID=run_id, REDIS_CLIENT=client, BENCH_PACK=str(int(variant == 'packed')))
            cmd = ['taskset', '-c', str(args.cpu), 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, bench.PORT, 'zstd',
                   kind, str(size), str(JOBS), str(repeat)]
            raw = subprocess.check_output(cmd, env=env, text=True)
            if not raw.startswith('{'):
                raise RuntimeError(raw[:800])
            row = json.loads(raw)
            row.update(variant=variant, source_sha256=digest, cpu=args.cpu)
            validate(row, case)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(*case, flush=True)


def summarize(args):
    groups, digests, cpus = defaultdict(dict), defaultdict(set), set()
    with args.samples.open() as inp:
        for case, row in zip(plan(), map(json.loads, inp), strict=True):
            validate(row, case)
            digests[row['variant']].add(row['source_sha256'])
            cpus.add(row['cpu'])
            values = bench.measure(row)
            values['frame_B'] = row['frame_bytes'] / row['n']
            groups[case[1:]][case[0]] = values
    if (digests['v0.3.0'] != {BASELINE} or len(cpus) != 1 or len(digests['default']) != 1
            or digests['default'] != digests['packed']):
        raise ValueError('Inconsistent benchmark sources or CPU')
    rows = []
    for key, batches in groups.items():
        record = dict(zip(('transport', 'kind', 'size', 'variant'), key))
        for field in ('resp_B', 'enqueue_B', 'frame_B', 'jobs_s', 'php_us', 'redis_us', 'full_cpu_us',
                      'read_php_us', 'php_extra_B', 'read_extra_B', 'redis_queued_B', 'redis_retained_B'):
            values = [v[field] for v in batches.values()]
            record[field] = round(median(values), 3)
            if field == 'jobs_s':
                record['jobs_s_min'] = round(min(values), 3)
                record['jobs_s_max'] = round(max(values), 3)
            for label, variant in [('baseline', 'v0.3.0'), ('default', 'default')]:
                control = groups[(*key[:3], variant)]
                changes = [100 * (v[field] / control[i][field] - 1) for i, v in batches.items()]
                record[field + '_vs_' + label + '_pct'] = round(median(changes), 3)
        rows.append(record)
    with args.summary.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    print(len(rows), 'groups,', sum(len(g) for g in groups.values()) * JOBS, 'verified jobs')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('samples', type=Path)
    parser.add_argument('summary', type=Path)
    parser.add_argument('--horizon', type=Path, help='Run new batches. Omit to rebuild the CSV from saved samples.')
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--cpu', type=int, default=2)
    opts = parser.parse_args()
    if opts.horizon:
        if not opts.baseline:
            parser.error('Provide --baseline with --horizon')
        run(opts)
    summarize(opts)
