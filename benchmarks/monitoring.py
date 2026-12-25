"""Run full queue + Horizon workflows with job tags and no matching monitors."""
import argparse
import csv
import json
import os
import subprocess
import sys
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance as bench

bench.PORT = '16421'


def plan():
    for rep in range(1, 5):
        for client in ('phpredis', 'predis'):
            for count in (0, 4096):
                for encrypted in (False, True):
                    for variant in (bench.VARIANTS if rep % 2 else reversed(bench.VARIANTS)):
                        yield rep, client, count, encrypted, variant


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('ID_QUEUE_', 'REDIS_'))}
    env.update(REDIS_PORT=bench.PORT, BENCH_DISPOSABLE_REDIS_PORT=bench.PORT, BENCH_TAGS='0')
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp, bench.disposable_redis(args.cpu) as run_id, args.samples.open('x') as out:
        sources = {}
        for variant, source in zip(bench.VARIANTS, (args.baseline, bench.HERE.parent)):
            script, digest = bench.snapshot(source, Path(tmp) / variant)
            subprocess.run(['patch', '--batch', '-p0', '-i', bench.HERE / 'monitoring.patch'],
                           cwd=script.parent, check=True)
            sources[variant] = script, digest
        for rep, client, count, encrypted, variant in plan():
            script, digest = sources[variant]
            env.update(BENCH_REDIS_ID=run_id, REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)),
                       BENCH_SET_SIZE=str(count))
            cmd = ['taskset', '-c', str(args.cpu), 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, bench.PORT, 'zstd',
                   'catalog', '4096', '100', str(rep)]
            row = json.loads(subprocess.check_output(cmd, env=env))
            row.update(variant=variant, source_sha256=digest, cpu=args.cpu)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)


def summarize(args):
    groups, digests = {}, {}
    fields = ('repeat', 'transport', 'setSize', 'encrypted', 'variant')
    with args.samples.open() as f:
        for key, row in zip(plan(), map(json.loads, f), strict=True):
            if (tuple(row[k] for k in fields) != key or row['n'] != 100 or row['compressed'] != 100
                    or row['size'] != 4096 or row['monitored'] or row['codec'] != 'zstd'):
                raise ValueError('Unexpected batch or sample order')
            if digests.setdefault(key[-1], row['source_sha256']) != row['source_sha256']:
                raise ValueError('Source changed between batches')
            groups.setdefault(key[1:-1], {}).setdefault(key[-1], []).append(bench.measure(row))
    rows = []
    for key, variants in groups.items():
        row = dict(zip(fields[1:-1], key))
        for metric in ('resp_B', 'jobs_s', 'php_us', 'redis_us', 'full_cpu_us', 'php_extra_B'):
            a, b = (median(r[metric] for r in variants[name]) for name in bench.VARIANTS)
            row.update({metric + '_baseline': round(a, 3), metric: round(b, 3),
                        metric + '_change_pct': round(100 * (b / a - 1), 3)})
        rows.append(row)
    with args.summary.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('samples', type=Path)
    parser.add_argument('summary', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--cpu', type=int, default=1)
    args = parser.parse_args()
    if args.horizon and args.baseline:
        run(args)
    summarize(args)
