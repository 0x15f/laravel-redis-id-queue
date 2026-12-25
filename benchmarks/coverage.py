"""Run additional queue workloads alongside the main Horizon matrix."""
import argparse
import csv
import json
import os
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance as bench

# Driver, codec, field, bytes, encrypted, number of jobs expected to compress.
CASES = {
    'small': ('redis-id', 'none', 'catalog', 256, False, 0),
    'plain': ('redis-id', 'zstd', 'catalog', 4096, False, 60),
    'tagged': ('horizon-id', 'lz4', 'catalog', 4096, False, 60),
    'binary': ('horizon-id', 'zstd', 'binary', 65536, True, 0),
}
CLIENTS = ('phpredis', 'predis')


def matrix(args):
    if args.small_predis:
        return ('predis',), {'small': CASES['small']}, range(1, 17), 500
    return CLIENTS, CASES, range(1, 5), 60


def validate(row, jobs):
    driver, codec, kind, size, encrypted, count = CASES[row['case']]
    if (row['mode'], row['codec'], row['kind'], row['size'], row['encrypted'], row['compressed']) != (
            driver, codec, kind, size, encrypted, count):
        raise RuntimeError('Unexpected driver, payload or compression result')
    if row['n'] != jobs or row['monitored'] != (driver == 'horizon-id') or bool(row['dashboard']) != row['monitored']:
        raise RuntimeError('Unexpected job count or dashboard configuration')


def run(args):
    bench.PORT = '16389'
    if (args.baseline / 'VERSION').read_text().strip() != '0.3.0':
        raise ValueError('Expected the v0.3.0 checkout')
    if args.cpu not in os.sched_getaffinity(0):
        raise ValueError('Select an available CPU')
    env = dict(os.environ, REDIS_PORT=bench.PORT, BENCH_DISPOSABLE_REDIS_PORT=bench.PORT)
    for key in list(env):
        if key in ('REDIS_URL', 'REDIS_USERNAME', 'REDIS_PASSWORD', 'REDISCLI_AUTH') or key.startswith('ID_QUEUE_'):
            del env[key]
    with TemporaryDirectory() as tmp, bench.disposable_redis(args.cpu) as run_id, args.output.open('x') as out:
        env['BENCH_REDIS_ID'] = run_id
        scripts = {}
        for label, source in zip(bench.VARIANTS, (args.baseline, bench.HERE.parent)):
            script, digest = bench.snapshot(source, Path(tmp) / label)
            subprocess.run(['patch', '--batch', '-p0', '-i', bench.HERE / 'coverage.patch'], cwd=script.parent, check=True)
            scripts[label] = script, digest
        root = args.horizon.resolve()
        clients, cases, repeats, jobs = matrix(args)
        for repeat in repeats:
            for client in clients:
                for case, (mode, codec, kind, size, encrypted, _) in cases.items():
                    env.update(REDIS_CLIENT=client, BENCH_DRIVER=mode, BENCH_TAGS=str(int(mode == 'horizon-id')),
                               BENCH_ENCRYPTED=str(int(encrypted)))
                    for variant in (bench.VARIANTS if repeat % 2 else reversed(bench.VARIANTS)):
                        script, digest = scripts[variant]
                        cmd = ['taskset', '-c', str(args.cpu), 'php', '-d', 'opcache.enable_cli=0',
                               '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, bench.PORT,
                               codec, kind, str(size), str(jobs), str(repeat)]
                        row = json.loads(subprocess.check_output(cmd, text=True, env=env))
                        row.update(variant=variant, source_sha256=digest, cpu=args.cpu, case=case)
                        if row['transport'] != client:
                            raise RuntimeError('Wrong client')
                        validate(row, jobs)
                        print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
                        print(repeat, client, case, variant, flush=True)


def metrics(row):
    queue = [row['enqueue'], row['drain']]
    phases = queue + ([row['dashboard']] if row['dashboard'] else [])
    n = row['n']
    return dict(
        jobs_s=n * 1e6 / sum(p['elapsed_us'] for p in queue),
        php_cpu_us=sum(p['php_cpu_us'] for p in queue) / n,
        redis_cpu_us=sum(p['redis']['cpu_us'] for p in queue) / n,
        full_cpu_us=sum(p['php_cpu_us'] + p['redis']['cpu_us'] for p in phases) / n,
        traffic_B=sum(p['redis']['total_bytes'] for p in phases) / n,
        php_extra_B=max(p['php_extra_bytes'] for p in queue),
        redis_queued_B=row['enqueue']['redis']['memory_delta_bytes'] / n,
        redis_retained_B=row['redis_retained_delta'] / n,
    )


def summarize(args):
    clients, cases, repeats, jobs = matrix(args)
    groups = defaultdict(dict)
    sources = defaultdict(set)
    with args.input.open() as f:
        for row in map(json.loads, f):
            validate(row, jobs)
            key = row['transport'], row['case'], row['variant']
            sources[row['variant']].add(row['source_sha256'])
            if row['repeat'] in groups[key]:
                raise ValueError('Duplicate repetition')
            groups[key][row['repeat']] = metrics(row)
    if set(groups) != {(c, k, v) for c in clients for k in cases for v in bench.VARIANTS} or any(
            len(s) != 1 for s in sources.values()) or any(set(g) != set(repeats) for g in groups.values()):
        raise ValueError('Incomplete matrix or mixed code snapshots')
    rows = []
    for key, samples in sorted(groups.items()):
        record = dict(zip(('transport', 'case', 'variant'), key))
        for metric in samples[1]:
            values = [s[metric] for s in samples.values()]
            record[metric] = round(median(values), 3)
            if metric == 'jobs_s':
                record['min_jobs_s'], record['max_jobs_s'] = round(min(values), 3), round(max(values), 3)
        rows.append(record)
    with args.output.open('x') as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys(), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    start = commands.add_parser('run')
    start.add_argument('horizon', type=Path)
    start.add_argument('baseline', type=Path)
    start.add_argument('output', type=Path)
    start.add_argument('--cpu', type=int, default=1)
    start.set_defaults(func=run)
    report = commands.add_parser('summarize')
    report.add_argument('input', type=Path)
    report.add_argument('output', type=Path)
    report.set_defaults(func=summarize)
    for command in (start, report):
        command.add_argument('--small-predis', action='store_true', help='Retest only small Predis jobs in 16 pairs of 500')
    opts = parser.parse_args()
    opts.func(opts)
