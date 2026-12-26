#!/usr/bin/env python3
"""Rebuild the successful job comparisons from raw samples, without Redis."""
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

sys.dont_write_bytecode = True
from summary import measure

RESULTS = Path(__file__).resolve().parents[1] / 'results'
SOURCES = {
    'v0.3.0': '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989',
    'previous': '18e8096c5640910d2694d0a9abd9f2ac04cf0cc6e3cd8a6ac451693ba64a0b21',
    'candidate': '4818aab92b206132c4dce2b68ea599141460ef458b13b2d04b42a0fbc46f0cee',
}
FIELDS = ('transport', 'mode', 'kind', 'size', 'encrypted', 'batch', 'retry')
METRICS = ('jobs_s', 'php_us', 'redis_us', 'php_extra_B', 'resp_B', 'full_cpu_us', 'redis_queued_B', 'redis_retained_B')


def compare(name, files, cases, jobs, repeats=range(1, 7)):
    groups = defaultdict(lambda: defaultdict(dict))
    for file in files:
        with (RESULTS / (file + '.jsonl')).open() as source:
            for row in map(json.loads, source):
                version = row['variant']
                key = tuple(row.get(field) for field in FIELDS)
                samples = groups[key][version]
                if (row['source_sha256'] != SOURCES[version] or row['repeat'] in samples
                        or row['n'] != jobs or row['monitored'] or row['codec'] != 'zstd'
                        or row.get('lazy_events') or row.get('reuse_pending')):
                    raise ValueError(f'Unexpected sample in {file} for {key}')
                if name != 'Delayed':
                    commands = sum(row[p]['redis']['commands'] for p in ('enqueue', 'drain'))
                    if commands != jobs * {'v0.3.0': 66, 'previous': 58, 'candidate': 55}[version]:
                        raise ValueError(f'Unexpected Redis operation count in {file}')
                samples[row['repeat']] = measure(row)
    if len(groups) != cases or any(set(group) != set(SOURCES) for group in groups.values()):
        raise ValueError(f'Incomplete {name} comparison')
    for group in groups.values():
        for version, samples in group.items():
            if set(samples) != set(repeats):
                raise ValueError('Unexpected repetitions')
            group[version] = {m: median(s[m] for s in samples.values()) for m in METRICS}
    for ref in ('v0.3.0', 'previous'):
        changes = {}
        for metric in METRICS:
            changes[metric] = [100 * (g['candidate'][metric] / g[ref][metric] - 1) for g in groups.values()
                               if g[ref][metric] > 0 and g['candidate'][metric] > 0]
        values = [f'{median(v):+.2f}%' if len(v) == cases else 'n/a' for v in changes.values()]
        print(name, ref, f"{sum(x > 0 for x in changes['jobs_s'])}/{cases}", *values)


if __name__ == '__main__':
    print('Workload reference faster', *METRICS)
    compare('Immediate', ['success-phpredis', 'success-predis'], 16, 60)
    compare('Delayed', ['success-due'], 28, 60, (1, 4, 5))
