#!/usr/bin/env python3
"""Summarize fresh Horizon connections, including the marker write."""
import argparse
import csv
import json
from collections import defaultdict
from statistics import median


def plan():
    for client in ('phpredis', 'predis'):
        for n in (1, 8, 64):
            for trial in range(1, 13):
                for mode in (('off', 'on') if trial % 2 else ('on', 'off')):
                    yield client, n, trial, mode


def summarize(raw, csv_path, tagged=None):
    groups = defaultdict(list)
    jobs = 0
    with open(raw) as source:
        for case, row in zip(plan(), map(json.loads, source), strict=True):
            client, n, trial, mode = case
            if tagged:
                inline = tagged == 'current' and mode == 'on'
                if (row['tagged'] is not True or row['previous'] != (tagged == 'previous')
                        or (row['cards'], row['members']) != ((n, 0) if inline else (0, n))):
                    raise ValueError(f'Unexpected tag lookup for {case}')
            elif row.get('tagged'):
                raise ValueError('Select --tagged for tagged job measurements')
            if (tuple(row[k] for k in ('client', 'n', 'trial', 'mode')) != case
                    or row['markers'] != int(mode == 'on') or row['scripts'] != (n if mode == 'on' else 2*n)
                    or min(row[k] for k in ('cpu', 'redisCpu', 'peak', 'traffic', 'elapsed')) <= 0):
                raise ValueError(f'Unexpected sample for {case}')
            jobs += n
            groups[client, n, mode].append((row['elapsed']/n, row['cpu']/n, row['redisCpu']/n, row['peak'],
                                            row['traffic']/n, row['markers'], row['scripts']))
    with open(csv_path, 'x') as output:
        writer = csv.writer(output, lineterminator='\n')
        writer.writerow(['client', 'n', 'mode', 'enqueue_us', 'php_us', 'redis_us', 'peak_B',
                         'enqueue_B', 'markers', 'scripts'])
        for key, values in groups.items():
            writer.writerow([*key, *(round(median(v), 4) for v in zip(*values))])
    print(jobs, 'verified pushes from fresh Horizon connections')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw')
    parser.add_argument('csv')
    parser.add_argument('--tagged', choices=['previous', 'current'])
    args = parser.parse_args()
    summarize(args.raw, args.csv, args.tagged)
