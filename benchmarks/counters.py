#!/usr/bin/env python3
"""Measure Horizon queue keys before and after delivery. Flushes a dedicated Redis on port 16386."""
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
import performance

SOURCES = {
    'v0.3.0': '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989',
    'c5ff423': '4818aab92b206132c4dce2b68ea599141460ef458b13b2d04b42a0fbc46f0cee',
    'dense': '7ee378db03069cf9a23593c7ed6f00959ef3b90bede2f5f7d655fb0bce436888',
}
CASES = [('catalog', 256, 150), ('catalog', 256, 650), ('catalog', 4096, 150), ('mixed', 65536, 60)]
VERSIONS = (*SOURCES, 'sparse')
KEY = 'bench:queue:idq:{default}'


def plan():
    for client in ('phpredis', 'predis'):
        for kind, size, count in CASES:
            for encrypted in (False, True):
                for i in range(4):
                    for pos in (0, 1, 3, 2):
                        yield client, kind, size, count, encrypted, i + 1, VERSIONS[(pos + i) % 4]


def prepare(source, target, version):
    script, digest = performance.snapshot(source, target)
    if digest != SOURCES[version]:
        raise ValueError('Unexpected source for ' + version)
    subprocess.run(['patch', '--batch', '-p0', '-i', performance.HERE / 'memory.patch'],
                   cwd=script.parent, check=True)
    if version == 'dense':
        php = script.read_text()
        hook = "'compress_encrypted' => true,"
        if php.count(hook) != 1:
            raise ValueError('Expected one queue configuration')
        script.write_text(php.replace(hook, hook + " 'sparse_attempts' => getenv('BENCH_SPARSE') === '1',"))
    return script, digest


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT='16386', BENCH_DISPOSABLE_REDIS_PORT='16386', BENCH_REDIS_ID=args.run_id, BENCH_TAGS='0')
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp, args.raw.open('x') as out:
        trees = zip(SOURCES, (args.baseline, args.previous, performance.HERE.parent), strict=True)
        copies = {v: prepare(src, Path(tmp) / v, v) for v, src in trees}
        copies['sparse'] = copies['dense']
        for client, kind, size, count, encrypted, repeat, version in plan():
            script, digest = copies[version]
            env.update(REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)),
                       BENCH_SPARSE=str(int(version == 'sparse')))
            cmd = ['php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root,
                   '16386', 'zstd', kind, str(size), str(count), str(repeat)]
            result = subprocess.run(cmd, env=env, text=True, capture_output=True)
            if result.returncode:
                raise RuntimeError(result.stdout + result.stderr)
            row = json.loads(result.stdout)
            row.update(version=version, source_sha256=digest,
                       memory=[json.loads(line) for line in result.stderr.splitlines()])
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(client, kind, size, count, encrypted, repeat, version, flush=True)


def summarize(args):
    groups = defaultdict(list)
    fields = ('transport', 'kind', 'size', 'n', 'encrypted', 'repeat', 'version')
    with args.raw.open() as source:
        for case, row in zip(plan(), map(json.loads, source), strict=True):
            n, version = row['n'], row['version']
            before, queued, retained = row['memory']
            attempts = queued[1].get(KEY + ':attempts', 0)
            if (tuple(row[k] for k in fields) != case or row['monitored'] or row['codec'] != 'zstd'
                    or row['source_sha256'] != SOURCES['dense' if version == 'sparse' else version]
                    or row['compressed'] != (0 if row['size'] == 256 else n)
                    or [before[0], queued[0], retained[0]] != ['before', 'queued', 'retained']
                    or before[2] or (attempts == 0) != (version == 'sparse')
                    or KEY + ':bodies' not in queued[1] or any(k.startswith(KEY) for k in retained[1])
                    or any('record' not in p[1] or sum(p[1].values()) != p[2] for p in (queued, retained))):
                raise ValueError(f'Unexpected sample {case}')
            metrics = performance.measure(row)
            data = {k: metrics[k] for k in ('jobs_s', 'php_us', 'redis_us', 'php_extra_B', 'resp_B', 'full_cpu_us')}
            data.update(queued_B=queued[2]/n, attempts_B=attempts/n, retained_B=retained[2]/n,
                        queue_only_B=sum(v for k, v in queued[1].items() if k.startswith(KEY))/n,
                        operations=sum(row[p]['redis']['commands'] for p in ('enqueue', 'drain'))/n)
            groups[(*case[:5], version)].append(data)
    with args.csv.open('x') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow([*fields[:5], 'version', *data])
        for key, samples in groups.items():
            writer.writerow([*key, *(round(median(s[k] for s in samples), 4) for k in data)])
    print(sum(k[3] * len(g) for k, g in groups.items()), 'verified jobs')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--run-id', help='Run ID from the private socket of your disposable instance')
    args = parser.parse_args()
    if args.horizon:
        if not all((args.baseline, args.previous, args.run_id)):
            parser.error('Provide both source trees and the disposable run ID')
        run(args)
    summarize(args)
