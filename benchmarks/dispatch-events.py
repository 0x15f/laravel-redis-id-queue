#!/usr/bin/env python3
"""Compare event JSON construction on identical commands, alternating snapshot order."""
import argparse
import csv
import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

sys.dont_write_bytecode = True
from counters import DISPATCH_JSON
from performance import HERE, fingerprint

SIZES = [4096, 16384, 65536, 262144, 1048576]


def plan():
    for trial in range(1, 9):
        versions = ('previous', 'current')
        for variant in versions if trial % 2 else reversed(versions):
            yield trial, variant


def run(args):
    roots = {'previous': args.previous, 'current': HERE.parent}
    for variant, root in roots.items():
        if fingerprint(root) != DISPATCH_JSON[variant]:
            raise ValueError('Unexpected source for ' + variant)
    with args.raw.open('x') as out:
        for trial, variant in plan():
            cmd = ['php', '-d', 'opcache.enable_cli=0', HERE / 'dispatch-events.php',
                   args.horizon, roots[variant], variant, str(trial)]
            for row in map(json.loads, subprocess.check_output(cmd, text=True).splitlines()):
                row['source_sha256'] = DISPATCH_JSON[variant]
                print(json.dumps(row, separators=(',', ':')), file=out)


def summarize(args):
    groups = defaultdict(list)
    cases = ((trial, variant, size, kind) for trial, variant in plan()
             for size in (SIZES if trial % 2 else reversed(SIZES))
             for kind in ('base64', 'serialized', 'unicode'))
    total = 0
    with args.raw.open() as raw:
        for expected, row in zip(cases, map(json.loads, raw), strict=True):
            trial, variant, size, kind = expected
            if (tuple(row[k] for k in ('trial', 'variant', 'size', 'kind')) != expected
                    or row['iterations'] != 8388608 // size or min(row['peak'], row['cpu']) <= 0
                    or row['source_sha256'] != DISPATCH_JSON[variant]):
                raise ValueError(f'Invalid sample for {expected}')
            total += row['iterations']
            groups[size, kind, variant].append((row['cpu'] / row['iterations'], row['peak']))
    with args.csv.open('x') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow(['size', 'kind', 'variant', 'cpu_us', 'peak_B'])
        for key, samples in groups.items():
            writer.writerow([*key, *(round(median(values), 4) for values in zip(*samples))])
    print(total, 'timed pairs of event strings')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--previous', type=Path)
    args = parser.parse_args()
    if args.horizon:
        if not args.previous:
            parser.error('Use --previous for a fresh run')
        run(args)
    summarize(args)
