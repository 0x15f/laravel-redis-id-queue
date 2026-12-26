#!/usr/bin/env python3
"""Compare the same producer with and without eager Laravel payload access."""
import argparse
import csv
import json
from collections import defaultdict
from statistics import median


def plan():
    for client in ('phpredis', 'predis'):
        for encrypted in (False, True):
            for size, n in [(65536, 20), (262144, 8)]:
                for read in (False, True):
                    for trial in range(1, 9):
                        for mode in (('off', 'on') if trial % 2 else ('on', 'off')):
                            yield client, encrypted, size, n, read, trial, mode


def summarize(raw, csv_path):
    groups = defaultdict(list)
    jobs = 0
    with open(raw) as source:
        for case, row in zip(plan(), map(json.loads, source), strict=True):
            client, encrypted, size, n, read, trial, mode = case
            if (tuple(row[k] for k in ('client', 'encrypted', 'size', 'n', 'read', 'trial', 'mode')) != case
                    or row['seen'] != 2*n or row['reads'] != 2*n*read
                    or min(row[k] for k in ('cpu', 'redisCpu', 'peak', 'traffic', 'elapsed')) <= 0):
                raise ValueError(f'Unexpected listener sample for {case}')
            jobs += n
            groups[client, encrypted, size, read, mode].append((
                row['elapsed']/n, row['cpu']/n, row['redisCpu']/n, row['peak'], row['traffic']/n))
    with open(csv_path, 'x') as output:
        writer = csv.writer(output, lineterminator='\n')
        writer.writerow(['client', 'encrypted', 'size', 'read', 'mode', 'enqueue_us',
                         'php_us', 'redis_us', 'peak_B', 'enqueue_B'])
        for key, values in groups.items():
            writer.writerow([*key, *(round(median(v), 4) for v in zip(*values))])
    print(jobs, 'verified pushes with Laravel listeners')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw')
    parser.add_argument('csv')
    args = parser.parse_args()
    summarize(args.raw, args.csv)
