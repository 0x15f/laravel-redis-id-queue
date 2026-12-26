#!/usr/bin/env python3
"""Run matched delayed dispatch and release batches on a disposable Redis."""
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

bench.PORT = '16419'
VERSIONS = ('v0.3.0', 'previous', 'candidate')
REFERENCES = {
    'v0.3.0': '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989',
    'previous': '2e2a61cae910736bd2c2dd09076b5176d849c572aa0e470bf91c1849382dbed3',
}
FIELDS = ('mode', 'retry', 'batch', 'encrypted', 'kind', 'size')
CASES = [
    ('redis-id', False, 1, False, 'catalog', 4096),
    ('redis-id', True, 1, True, 'catalog', 4096),
    ('horizon-id', False, 1, False, 'catalog', 256),
    ('horizon-id', False, 1, False, 'catalog', 4096),
    ('horizon-id', False, 1, True, 'catalog', 4096),
    ('horizon-id', False, 1, True, 'mixed', 65536),
    ('horizon-id', False, 100, True, 'catalog', 4096),
    ('horizon-id', False, 100, True, 'mixed', 65536),
    ('horizon-id', True, 1, True, 'catalog', 4096),
]


def plan(rotation=False):
    for repeat, versions in enumerate(itertools.permutations(VERSIONS), 1):
        # ABC, BCA and CAB place every build in each position exactly once.
        if rotation and repeat not in (1, 4, 5):
            continue
        for client in ('phpredis', 'predis'):
            for case in CASES:
                for label in versions:
                    yield repeat, client, case, label


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT=bench.PORT, BENCH_DISPOSABLE_REDIS_PORT=bench.PORT, BENCH_TAGS='0')
    root = args.horizon.resolve()
    if args.cpu not in os.sched_getaffinity(0) or args.jobs < 5:
        raise ValueError('Use an available CPU and at least 5 jobs per batch')
    with TemporaryDirectory() as tmp, args.raw.open('x') as out, bench.disposable_redis(args.cpu) as run_id:
        copies = {}
        for label, source in zip(VERSIONS, (args.baseline, args.previous, args.candidate)):
            script, digest = bench.snapshot(source, Path(tmp) / label)
            if label in REFERENCES and REFERENCES[label] != digest:
                raise ValueError('Wrong source tree for '+label)
            subprocess.run(['patch', '--batch', '-p0', '-i', bench.HERE / 'due.patch'], cwd=script.parent, check=True)
            copies[label] = script, digest
        for repeat, client, case, label in plan(getattr(args, 'rotation', False)):
            mode, retry, batch, encrypted, kind, size = case
            script, digest = copies[label]
            env.update(BENCH_REDIS_ID=run_id, REDIS_CLIENT=client, BENCH_DRIVER=mode, BENCH_BATCH=str(batch),
                       BENCH_RETRY=str(int(retry)), BENCH_ENCRYPTED=str(int(encrypted)))
            cmd = ['taskset', '-c', str(args.cpu), 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, bench.PORT, 'zstd',
                   kind, str(size), str(args.jobs), str(repeat)]
            data = subprocess.check_output(cmd, env=env, text=True)
            if not data.startswith('{'):
                raise RuntimeError(data[:1000])
            row = json.loads(data)
            row.update(variant=label, source_sha256=digest, cpu=args.cpu)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(repeat, client, case, label, flush=True)


def summarize(args, include_worker=False):
    worker_metrics = ('worker_php_us', 'worker_redis_us', 'worker_extra_B', 'worker_jobs_s') if include_worker else ()
    groups, hashes, setups = {}, {label: set() for label in VERSIONS}, set()
    with args.raw.open() as f:
        for expected, row in zip(plan(getattr(args, 'rotation', False)), map(json.loads, f), strict=True):
            case = tuple(row[key] for key in FIELDS)
            key = row['repeat'], row['transport'], case, row['variant']
            if (key != expected or row['monitored'] or row['codec'] != 'zstd'
                    or row['compressed'] != (0 if row['size'] == 256 else row['n'])):
                raise ValueError(f'Unexpected sample {key}')
            hashes[row['variant']].add(row['source_sha256'])
            setups.add((row['cpu'], row['n']))
            groups.setdefault((row['transport'], *case), {}).setdefault(row['variant'], []).append(bench.measure(row))
            if include_worker:
                drain = row['drain']
                groups[(row['transport'], *case)][row['variant']][-1].update(
                    worker_php_us=drain['php_cpu_us'] / row['n'],
                    worker_redis_us=drain['redis']['cpu_us'] / row['n'],
                    worker_extra_B=drain['php_extra_bytes'],
                    worker_jobs_s=row['n'] * 1e6 / drain['elapsed_us'],
                )
    if len(setups) != 1 or any(len(g) != 1 for g in hashes.values()):
        raise ValueError('Changed source, CPU or sample size')
    if any(hashes[k] != {v} for k, v in REFERENCES.items()):
        raise ValueError('Wrong reference source')
    output = []
    for key, versions in groups.items():
        for label, samples in versions.items():
            row = dict(zip(('transport', *FIELDS), key), variant=label, jobs=len(samples) * next(iter(setups))[1])
            for metric in ('jobs_s', 'php_us', 'redis_us', 'php_extra_B', 'queue_B', 'drain_B', 'resp_B',
                           'full_cpu_us', 'redis_queued_B', 'redis_retained_B', *worker_metrics):
                row[metric] = round(median(s[metric] for s in samples), 3)
                if metric.startswith('redis_') and metric.endswith('_B'):
                    continue  # Server-wide memory deltas can be negative after cleanup.
                for ref in VERSIONS[:-1]:
                    values = [100 * (s[metric] / r[metric] - 1) for s, r in zip(samples, versions[ref]) if r[metric]]
                    row[f'{metric}_vs_{ref}_pct'] = round(median(values), 3) if len(values) == len(samples) else None
            output.append(row)
    with args.csv.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(output[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(output)
    print(sum(r['jobs'] for r in output), 'verified jobs', hashes)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--candidate', type=Path, default=bench.HERE.parent)
    parser.add_argument('--cpu', type=int, default=3)
    parser.add_argument('--jobs', type=int, default=100)
    args = parser.parse_args()
    if args.horizon:
        if args.baseline is None or args.previous is None:
            parser.error('New measurements require --baseline and --previous')
        run(args)
    summarize(args)
