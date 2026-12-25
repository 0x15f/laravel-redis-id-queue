#!/usr/bin/env python3
"""Compare v0.3.0 with this checkout using an isolated Redis instance."""
import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import contextmanager
from itertools import permutations
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
from summary import measure

HERE = Path(__file__).resolve().parent
IMAGE = 'redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2'
PORT = '16385'
VARIANTS = ('v0.3.0', 'candidate')
CASES = (('catalog', 256), ('catalog', 4096), ('catalog', 65536), ('mixed', 65536))


def fingerprint(source):
    digest = hashlib.sha256()
    for folder in ('config', 'src'):
        for path in sorted((source / folder).rglob('*.php')):
            digest.update(str(path.relative_to(source)).encode() + b'\0')
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def snapshot(source, target):
    for folder in ('src', 'config'):
        shutil.copytree(source / folder, target / folder)
    bench = target / 'benchmarks'
    bench.mkdir()
    for file in ('horizon.php', 'Fixtures.php', 'RedisMeter.php'):
        shutil.copy(HERE / file, bench)
    subprocess.run(['patch', '--batch', '-p0', '-i', HERE / 'performance.patch'], cwd=bench, check=True)
    return bench / 'horizon.php', fingerprint(target)


@contextmanager
def disposable_redis(cpu):
    cpuset = ['--cpuset-cpus', str(cpu)] if cpu is not None else []
    cid = subprocess.check_output([
        'docker', 'run', '--rm', '-d', '--network', 'host', *cpuset, IMAGE, 'redis-server',
        '--bind', '127.0.0.1', '--port', PORT, '--unixsocket', '/tmp/bench.sock',
        '--save', '', '--appendonly', 'no',
    ], text=True).strip()
    try:
        for _ in range(50):
            info = subprocess.run(['docker', 'exec', cid, 'redis-cli', '-s', '/tmp/bench.sock', 'info', 'server'],
                                  text=True, capture_output=True)
            data = dict(line.split(':', 1) for line in info.stdout.splitlines() if ':' in line)
            if info.returncode == 0 and data.get('process_id') == '1' and 'run_id' in data:
                if cpu is not None:
                    status = subprocess.check_output(['docker', 'exec', cid, 'cat', '/proc/1/status'], text=True)
                    if f'Cpus_allowed_list:\t{cpu}' not in status.splitlines():
                        raise RuntimeError('Redis CPU pinning failed')
                yield data['run_id']
                return
            time.sleep(0.1)
        raise RuntimeError('Cannot verify disposable Redis process')
    finally:
        subprocess.run(['docker', 'rm', '-f', cid], check=True)


def run(args):
    root = args.horizon.resolve()
    if (args.baseline / 'VERSION').read_text().strip() != VARIANTS[0].removeprefix('v'):
        raise ValueError('Use a clean v0.3.0 baseline')
    if args.jobs < 5 or args.reps < 2 or args.reps % 2:
        raise ValueError('Use at least five jobs per batch and a positive even number of repetitions')
    if args.cpu is not None and args.cpu not in os.sched_getaffinity(0):
        raise ValueError('Select an available logical CPU')
    pin = ['taskset', '-c', str(args.cpu)] if args.cpu is not None else []
    env = dict(os.environ, REDIS_CLIENT=args.client, REDIS_PORT=PORT, BENCH_DISPOSABLE_REDIS_PORT=PORT, BENCH_TAGS='0')
    for key in list(env):
        if key in ('REDIS_URL', 'REDIS_USERNAME', 'REDIS_PASSWORD', 'REDISCLI_AUTH') or key.startswith('ID_QUEUE_'):
            del env[key]
    # Apply after sanitizing inherited queue settings. v0.3.0 ignores the flag.
    if args.reuse_pending:
        env['ID_QUEUE_REUSE_PENDING'] = 'true'
    sources = dict(zip(VARIANTS, (args.baseline, HERE.parent)))
    if getattr(args, 'previous', None):
        sources['previous'] = args.previous
    orders = list(permutations(sources))
    if args.reps % len(orders):
        raise ValueError(f'Use a multiple of {len(orders)} repetitions for balanced order')
    with TemporaryDirectory() as tmp, args.output.open('x') as out, disposable_redis(args.cpu) as run_id:
        env['BENCH_REDIS_ID'] = run_id
        copies = {label: snapshot(source, Path(tmp) / label)
                  for label, source in sources.items()}
        if args.lazy_events:
            subprocess.run(['patch', '--batch', '-p0', '-i', HERE / 'events.patch'],
                           cwd=copies['candidate'][0].parent, check=True)
        for repeat in range(1, args.reps + 1):
            for kind, size in CASES:
                for encrypted in (False, True):
                    env['BENCH_ENCRYPTED'] = str(int(encrypted))
                    for variant in orders[(repeat - 1) % len(orders)]:
                        script, digest = copies[variant]
                        cmd = [*pin, 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                               '-d', f'auto_prepend_file={root}/vendor/autoload.php',
                               script, root, PORT, 'zstd', kind, str(size), str(args.jobs), str(repeat)]
                        raw = subprocess.check_output(cmd, text=True, env=env)
                        if not raw.startswith('{'):
                            raise RuntimeError(raw[:800])
                        row = json.loads(raw)
                        if row.get('lazy_events', False) is not (args.lazy_events and variant == 'candidate'):
                            raise RuntimeError('Unexpected event settings')
                        if row['transport'] != args.client or row['encrypted'] != encrypted or row['monitored'] or row['codec'] != 'zstd':
                            raise RuntimeError('Unexpected benchmark mode')
                        if row['compressed'] != (0 if size == 256 else args.jobs):
                            raise RuntimeError(f'Unexpected number of compressed frames: {row["compressed"]}')
                        row.update(variant=variant, source_sha256=digest, cpu=args.cpu,
                                   reuse_pending=args.reuse_pending)
                        print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
                        print(repeat, kind, size, encrypted, variant, flush=True)


def summarize(args):
    groups = defaultdict(dict)
    digests = defaultdict(set)
    jobs = set()
    clients = set()
    modes = set()
    event_modes = set()
    with args.input.open() as f:
        for row in map(json.loads, f):
            # Older runs predate the opt-in mode and always used the default.
            requested = row.get('reuse_pending', False)
            if not isinstance(requested, bool):
                raise ValueError('Invalid reuse_pending setting')
            modes.add(requested)
            if len(modes) != 1:
                raise ValueError('Mixed reuse_pending modes. Summarize default and opt-in samples separately.')
            if row['variant'] == 'candidate':
                event_modes.add(row.get('lazy_events', False))
                if len(event_modes) != 1:
                    raise ValueError('Mixed candidate event settings')
            elif row.get('lazy_events'):
                raise ValueError('Unexpected baseline event settings')
            key = (row['kind'], row['size'], row['encrypted'], row['variant'])
            if row['repeat'] in groups[key] or row['monitored'] or row['codec'] != 'zstd':
                raise ValueError('Unexpected settings or duplicate sample')
            digests[row['variant']].add(row['source_sha256'])
            jobs.add(row['n'])
            clients.add(row['transport'])
            groups[key][row['repeat']] = measure(row)
    variants = (*VARIANTS, 'previous') if 'previous' in digests else VARIANTS
    expected = {(kind, size, encrypted, variant) for kind, size in CASES
                for encrypted in (False, True) for variant in variants}
    if set(groups) != expected or len(jobs) != 1 or len(clients) != 1 or any(len(v) != 1 for v in digests.values()):
        raise ValueError('Incomplete matrix or mixed sources')
    reps = len(next(iter(groups.values())))
    if reps % 2 or any(set(samples) != set(range(1, reps + 1)) for samples in groups.values()):
        raise ValueError('Missing repetitions or unbalanced groups')
    rows = []
    for key in sorted(groups):
        base = groups[(*key[:3], VARIANTS[0])]
        samples = groups[key]
        row = dict(zip(('kind', 'bytes', 'encrypted', 'variant'), key))
        row.update(transport=next(iter(clients)), reuse_pending=next(iter(modes)),
                   reps=reps, jobs=reps * next(iter(jobs)))
        if True in event_modes:
            row['lazy_events'] = row['variant'] == 'candidate'
        for metric in samples[1]:
            values = [value[metric] for value in samples.values()]
            ref = median(value[metric] for value in base.values())
            row[metric] = round(median(values), 3)
            row[metric + '_change_pct'] = round(100 * (median(values) / ref - 1), 3) if ref else None
            if metric in ('jobs_s', 'php_us', 'redis_us', 'php_extra_B', 'read_php_us', 'full_cpu_us'):
                row[metric + '_min'] = round(min(values), 3)
                row[metric + '_max'] = round(max(values), 3)
        rows.append(row)
    with args.output.open('x') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    print(sum(r['jobs'] for r in rows), 'verified jobs in', len(rows), 'groups')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    start = commands.add_parser('run')
    start.add_argument('horizon', type=Path)
    start.add_argument('baseline', type=Path)
    start.add_argument('output', type=Path)
    start.add_argument('--previous', type=Path, help='Also compare an intermediate revision in all six run orders')
    start.add_argument('--cpu', type=int, help='Pin both PHP and Redis to this Linux logical CPU')
    start.add_argument('--reuse-pending', action='store_true',
                       help='Request server-side reuse of the pending Horizon frame. v0.3.0 ignores this setting.')
    start.add_argument('--lazy-events', action='store_true',
                       help='Enable deferred Horizon event JSON on the candidate only (PHP 8.4+)')
    start.add_argument('--client', choices=['phpredis', 'predis'], default='phpredis')
    start.add_argument('--jobs', type=int, default=150)
    start.add_argument('--reps', type=int, default=4)
    start.set_defaults(func=run)
    report = commands.add_parser('summarize')
    report.add_argument('input', type=Path)
    report.add_argument('output', type=Path)
    report.set_defaults(func=summarize)
    check = commands.add_parser('fingerprint')
    check.add_argument('root', type=Path)
    check.set_defaults(func=lambda opts: print(fingerprint(opts.root)))
    args = parser.parse_args()
    args.func(args)
