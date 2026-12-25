#!/usr/bin/env python3
"""Compare ID_QUEUE_REUSE_PENDING off and on using the same source snapshot."""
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


def plan():
    for repeat in range(1, 5):
        for client in ('phpredis', 'predis'):
            for kind, size in bench.CASES:
                for encrypted in (False, True):
                    for reuse in ((False, True) if repeat % 2 else (True, False)):
                        yield repeat, client, kind, size, encrypted, reuse


def run(root, dest, cpu):
    if cpu not in os.sched_getaffinity(0):
        raise ValueError('Select an available Linux CPU')
    env = {k: v for k, v in os.environ.items() if not k.startswith(('ID_QUEUE_', 'REDIS_'))}
    env.update(REDIS_PORT=bench.PORT, BENCH_DISPOSABLE_REDIS_PORT=bench.PORT, BENCH_TAGS='0')
    with TemporaryDirectory() as tmp, dest.open('x') as out, bench.disposable_redis(cpu) as run_id:
        script, digest = bench.snapshot(bench.HERE.parent, Path(tmp))
        for repeat, client, kind, size, encrypted, reuse in plan():
            env.update(BENCH_REDIS_ID=run_id, REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)),
                       ID_QUEUE_REUSE_PENDING='true' if reuse else 'false')
            cmd = ['taskset', '-c', str(cpu), 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, bench.PORT, 'zstd',
                   kind, str(size), '150', str(repeat)]
            row = json.loads(subprocess.check_output(cmd, env=env))
            row.update(reuse_pending=reuse, source_sha256=digest, cpu=cpu)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(repeat, client, kind, size, encrypted, reuse, flush=True)


def summarize(source, dest):
    groups, snapshots = {}, set()
    fields = ('repeat', 'transport', 'kind', 'size', 'encrypted', 'reuse_pending')
    with source.open() as f:
        for expected, row in zip(plan(), map(json.loads, f), strict=True):
            if (tuple(row[k] for k in fields) != expected or row['monitored'] or row['codec'] != 'zstd'
                    or row['n'] != 150 or row['compressed'] != (0 if row['size'] == 256 else 150)):
                raise ValueError('Unexpected batch configuration or order')
            snapshots.add((row['source_sha256'], row['cpu']))
            groups.setdefault(expected[1:-1], {}).setdefault(expected[0], {})[expected[-1]] = bench.measure(row)
    if len(snapshots) != 1:
        raise ValueError('Source or CPU changed between batches')
    rows = []
    for key, samples in groups.items():
        row = dict(zip(fields[1:-1], key))
        for metric in ('resp_B', 'enqueue_B', 'jobs_s', 'enqueue_s', 'php_us', 'redis_us', 'full_cpu_us', 'php_extra_B'):
            off, on = ([pair[mode][metric] for pair in samples.values()] for mode in (False, True))
            changes = [100 * (b / a - 1) for a, b in zip(off, on)]
            if metric == 'enqueue_B' and max(changes) >= 0:
                raise ValueError('Expected less enqueue traffic with pending frame reuse')
            for label, value in [('off', median(off)), ('on', median(on)), ('paired_pct', median(changes)),
                                 ('min_pct', min(changes)), ('max_pct', max(changes))]:
                row[f'{metric}_{label}'] = round(value, 3)
        rows.append(row)
    with dest.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('samples', type=Path)
    parser.add_argument('summary', type=Path)
    parser.add_argument('--horizon', type=Path, help='Run new batches. Omit to rebuild the CSV from existing samples.')
    parser.add_argument('--cpu', type=int, default=2)
    args = parser.parse_args()
    if args.horizon:
        run(args.horizon.resolve(), args.samples, args.cpu)
    summarize(args.samples, args.summary)
