#!/usr/bin/env python3
"""Rebuild direct Store migration medians from balanced Redis replication trials."""
import csv
import json
import sys
from itertools import product, permutations
from statistics import median

VERSIONS = ('v0.3.0', '7f55613', 'candidate')
METRICS = ('replication_B', 'client_B', 'redis_us', 'php_us', 'elapsed_us', 'jobs_s', 'peak_B')
CASES = tuple(product(('phpredis', 'predis'), (1, 100, 1000), (False, True)))


def summarize(source, output):
    groups = {}
    hashes = {v: set() for v in VERSIONS}
    with open(source) as samples:
        rows = map(json.loads, samples)
        for order in permutations('abc'):
            for letter in order:
                version = VERSIONS['abc'.index(letter)]
                for case in CASES:
                    row = next(rows)
                    if (row['version'] != version or row['repeat'] != ''.join(order)
                            or (row['transport'], row['batch'], row['withBodies']) != case
                            or row['jobs'] != 2000 or row['calls'] != 1000 // row['batch']
                            or min(row[key] for key in METRICS) <= 0):
                        raise ValueError('Unexpected migration sample')
                    hashes[version].add(row['digest'])
                    groups.setdefault((*case, version), []).append(row)
        if next(rows, None) is not None or any(len(d) != 1 for d in hashes.values()):
            raise ValueError('Unexpected sample count or mixed sources')
    summary = []
    for (transport, batch, bodies, version), group in groups.items():
        row = dict(transport=transport, batch=batch, withBodies=bodies, version=version)
        for k in METRICS:
            row[k] = round(median(r[k] for r in group), 6)
            for ref in VERSIONS[:-1]:
                baseline = groups[transport, batch, bodies, ref]
                row[k + '_vs_' + ref + '_pct'] = round(median(
                    100 * (c[k] / b[k] - 1) for c, b in zip(group, baseline, strict=True)), 4)
        summary.append(row)
    with open(output, 'x') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(summary[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(summary)
    print('Verified', sum(r['jobs'] for g in groups.values() for r in g), 'transitions', hashes)


if __name__ == '__main__':
    summarize(*sys.argv[1:])
