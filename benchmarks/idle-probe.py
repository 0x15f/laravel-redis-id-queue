#!/usr/bin/env python3
"""Rotate runs on a dedicated loopback Redis. Replay is offline and validates command counts."""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

sys.dont_write_bytecode = True
from performance import fingerprint

HERE = Path(__file__).resolve().parent
SOURCES = {
    'v0.3.0': '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989',
    'previous': 'cccab0c002ecc27a8adc619ea8d2c1caa26272b4b7387541a59a4642282065b8',
    'off': 'bf04c9b34a65bd2a36b1814c89f3a3b3a619b0c7ce02190992c4574b21f608c3',
}
SOURCES['probe'] = SOURCES['off']
CASES = [(name, None, None) for name in ('empty', 'multi', 'future', 'held')]
CASES += [('jobs', size, gap) for size in (256, 4096, 65536) for gap in (0, 2, 12)]


def plan():
    for i in range(4):
        for client in ['phpredis', 'predis']:
            for j in (0, 1, 3, 2):
                yield client, tuple(SOURCES)[(i+j) % 4], i+1


def validate(row, expected, case):
    client, version, repeat = expected
    name, size, gap = case
    if ((row['client'], row['version'], row['repeat']) != expected
            or (row['case'], row.get('size'), row.get('gap')) != case
            or row['probe'] != (version == 'probe') or row['source'] != SOURCES[version]):
        raise ValueError(f'Unexpected sample {expected} {case}')
    n = row['n']
    baseline = version == 'v0.3.0'
    probe = version == 'probe'
    if name != 'jobs':
        fast = probe and name in ('empty', 'multi')
        scripts = 20 if fast else (1240 if baseline else 620)
        commands = 660 if fast else (3100 if baseline or name in ('future', 'held') else 1860)
        if n != 620:
            raise ValueError('Wrong poll count')
    else:
        if (n != 40 or row['encrypted'] != (size != 256) or row['tagged'] != (size == 4096)
                or len(row['latencies']) != n or min(row['latencies']) <= 0):
            raise ValueError('Invalid job or latency data')
        scripts = n * (8 + 2*gap if baseline else 6 + (min(2, gap) if probe else gap))
        # Count in-script Redis commands too. With two empties before each
        # arrival the 16-poll cooldown limits misses to six in forty jobs.
        commands = n * ((66 + 5*gap if baseline else 53 + 3*gap) + 2*row['tagged'])
        if probe:
            commands += {0: 0, 2: 6, 12: -19*n}[gap]
    m = row['metrics']
    redis = m['redis']
    if ((m['scripts'], redis['commands']) != (scripts, commands)
            or redis['total_bytes'] != redis['in_bytes'] + redis['out_bytes']
            or min(m['us'], m['cpu'], m['peak'], redis['total_bytes'], redis['cpu_us']) <= 0):
        raise ValueError(f"Check counters {expected} {case}: {m['scripts']}, {redis['commands']} vs {scripts}, {commands}")


def run(args):
    trees = {'previous': args.previous, 'v0.3.0': args.baseline, 'off': HERE.parent, 'probe': HERE.parent}
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    with args.raw.open('x') as raw:
        for client, version, repeat in plan():
            src = trees[version].resolve()
            digest = fingerprint(src)
            if digest != SOURCES[version]:
                raise ValueError('Unexpected source ' + version)
            cmd = ['php', '-d', 'opcache.enable_cli=0', HERE / 'idle-probe.php', args.horizon.resolve(),
                   src, client, version, args.run_id]
            out = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if out.returncode:
                raise RuntimeError(out.stdout[-500:] + out.stderr)
            for line, case in zip(out.stdout.splitlines(), CASES, strict=True):
                row = json.loads(line)
                row.update(source=digest, repeat=repeat)
                validate(row, (client, version, repeat), case)
                print(json.dumps(row, separators=(',', ':')), file=raw)
            raw.flush()
            print(client, version, repeat, flush=True)


def summarize(args):
    groups = defaultdict(list)
    jobs = empty = 0
    expected = ((e, case) for e in plan() for case in CASES)
    with args.raw.open() as raw:
        for row, (e, case) in zip(map(json.loads, raw), expected, strict=True):
            validate(row, e, case)
            n = row['n']
            if case[0] == 'jobs':
                jobs += n
                empty += n*row['gap']
            else:
                empty += n
            m = row['metrics']
            r = m['redis']
            values = dict(ops_s=n*1e6/m['us'], php_us=m['cpu']/n, redis_us=r['cpu_us']/n,
                          peak_B=m['peak'], bytes=r['total_bytes']/n, scripts=m['scripts']/n,
                          commands=r['commands']/n, pop_us=median(row.get('latencies', [0])))
            groups[(e[0], *case, e[1])].append(values)
    output = []
    for key, samples in groups.items():
        item = dict(zip(('client', 'case', 'size', 'gap', 'version'), key, strict=True))
        item.update({k: round(median(s[k] for s in samples), 4) for k in samples[0]})
        output.append(item)
    with args.csv.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(output[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(output)
    print(jobs, 'verified jobs and', empty, 'empty polls')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('raw', 'csv', '--horizon', '--baseline', '--previous'):
        parser.add_argument(name, type=Path)
    parser.add_argument('--run-id', help='Run ID of a disposable Redis on 127.0.0.1:16386')
    args = parser.parse_args()
    if any((args.horizon, args.baseline, args.previous, args.run_id)):
        if not (args.horizon and args.baseline and args.previous and re.fullmatch('[0-9a-f]{40}', args.run_id or '')):
            parser.error('Live runs require --horizon, --baseline, --previous and --run-id')
        run(args)
    summarize(args)
