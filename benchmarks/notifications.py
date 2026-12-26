#!/usr/bin/env python3
"""Compare polling with and without wake-up lists on isolated loopback Redis, port 16387."""
import argparse
import csv
import json
import os
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

sys.dont_write_bytecode = True
from performance import HERE, fingerprint
from counters import NOTIFICATIONS

VERSIONS = ('v0.3.0', '372a675', 'default', 'quiet')
CASES = ('idle', 'ready', 'due', 'reserved', 'busy', 'future')


def plan():
    for client in ('phpredis', 'predis'):
        for repeat in range(4):
            for i in (0, 1, 3, 2):
                yield client, repeat + 1, VERSIONS[(i + repeat) % 4]


def run(args):
    sources = dict(zip(VERSIONS, [args.baseline, args.previous, HERE.parent, HERE.parent], strict=True))
    env = {k: v for k, v in os.environ.items() if not k.startswith(('BENCH_', 'ID_QUEUE_', 'REDIS_'))}
    with args.raw.open('x') as out:
        for client, repeat, variant in plan():
            source = sources[variant]
            sha = fingerprint(source)
            if sha != NOTIFICATIONS[variant]:
                raise ValueError('Unexpected source for ' + variant)
            output = subprocess.check_output(['php', '-d', 'opcache.enable_cli=0', HERE / 'poll.php', source,
                                              args.horizon.resolve(), client, args.run_id, variant], env=env, text=True)
            for row in map(json.loads, output.splitlines()):
                row.update(repeat=repeat, source_sha256=sha)
                print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(client, repeat, variant, flush=True)


def summarize(args):
    fields = ('ops_per_s', 'php_cpu_us', 'redis_cpu_us', 'bytes')
    groups = defaultdict(list)
    expected = ((client, repeat, version, case) for client, repeat, version in plan() for case in CASES)
    with args.raw.open() as raw:
        for key, row in zip(expected, map(json.loads, raw), strict=True):
            if (tuple(row[k] for k in ('client', 'repeat', 'version', 'case')) != key
                    or NOTIFICATIONS[key[2]] != row['source_sha256'] or row['iterations'] != 500
                    or any(row[f] <= 0 for f in fields)):
                raise ValueError(f'Invalid sample {key}')
            groups[(key[0], key[3], key[2])].append(row)
    with args.csv.open('x') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow(['client', 'case', 'version', *fields])
        for key, rows in groups.items():
            writer.writerow([*key, *(round(median(r[f] for r in rows), 4) for f in fields)])
    print(sum(len(rows) for rows in groups.values()) * 500, 'verified iterations')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--run-id')
    args = parser.parse_args()
    if args.horizon:
        if not all((args.baseline, args.previous, args.run_id)):
            parser.error('Provide both source trees and the disposable run ID')
        run(args)
    summarize(args)
