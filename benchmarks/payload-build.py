#!/usr/bin/env python3
"""Compare Laravel payload creation using the same PHP fixture and three package snapshots."""
import argparse
import csv
import json
import subprocess
import sys
from collections import defaultdict
from itertools import permutations
from pathlib import Path
from statistics import median

sys.dont_write_bytecode = True
import counters
import performance

VERSIONS = ('v0.3.0', 'previous', 'current')
CASES = ('Invoice', 'BatchInvoice', 'EncryptedInvoice', 'TimedInvoice', 'AnnotatedInvoice', 'DynamicInvoice')


def plan():
    for trial, versions in enumerate(permutations(VERSIONS), 1):
        for version in versions:
            yield trial, version, 'forward' if trial % 2 else 'reverse'


def run(args):
    roots = dict(zip(VERSIONS, (args.baseline, args.previous, performance.HERE.parent), strict=True))
    for version, root in roots.items():
        if performance.fingerprint(root) != args.sources[version]:
            raise ValueError('Unexpected source for ' + version)
    with args.raw.open('x') as out:
        for trial, version, order in plan():
            command = ['php', '-d', 'opcache.enable_cli=0', performance.HERE / 'payload-build.php',
                       args.horizon, roots[version], order]
            result = subprocess.check_output(command, text=True)
            for item in map(json.loads, result.splitlines()):
                item.update(version=version, trial=trial, source_sha256=args.sources[version])
                print(json.dumps(item, separators=(',', ':')), file=out)


def summarize(args):
    groups = defaultdict(list)
    cases = ((trial, version, job) for trial, version, order in plan()
             for job in (CASES if order == 'forward' else reversed(CASES)))
    with args.raw.open() as source:
        for (trial, version, job), row in zip(cases, map(json.loads, source), strict=True):
            if ((row['trial'], row['version'], row['class']) != (trial, version, job)
                    or row['source_sha256'] != args.sources[version] or row['iterations'] != 3000
                    or min(row['cpu'], row['elapsed'], row['peak']) <= 0):
                raise ValueError('Invalid sample for ' + job)
            groups[job, version].append((row['cpu'] / row['iterations'], row['iterations'] * 1e9 / row['elapsed'],
                                         row['peak']))
    with args.csv.open('x') as output:
        writer = csv.writer(output, lineterminator='\n')
        writer.writerow(['class', 'version', 'php_us', 'payloads_s', 'extra_B'])
        for (job, version), values in groups.items():
            writer.writerow([job, version, *(round(median(v), 4) for v in zip(*values))])
    print(sum(len(v) for v in groups.values()) * 3000, 'timed payloads')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--attributes', action='store_true', help='Compare current payload creation with v0.3.0 and 89174d1')
    args = parser.parse_args()
    args.sources = counters.ATTRIBUTES if args.attributes else counters.DISPATCH
    if args.horizon:
        if not args.baseline or not args.previous:
            parser.error('Provide --baseline and --previous for a live run')
        run(args)
    summarize(args)
