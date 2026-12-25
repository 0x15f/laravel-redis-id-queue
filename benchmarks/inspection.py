"""Measure a full pendingJobs() list inspection with a fixed 64 KiB mixed field."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from statistics import median

sys.dont_write_bytecode = True

def run(args):
    candidates = {'v0.3.0': args.baseline, 'previous': args.previous, 'candidate': args.candidate}
    bench = args.candidate / 'benchmarks'
    sys.path.insert(0, str(bench))
    import performance
    performance.PORT = '16420'
    env = {k:v for k,v in os.environ.items() if not k.startswith(('ID_QUEUE_', 'REDIS_'))}
    with args.output.open('x') as out, tempfile.TemporaryDirectory() as tmp, performance.disposable_redis(args.cpu) as rid:
        env['BENCH_REDIS_ID'] = rid
        for name, root in candidates.items():
            for part in ('src', 'config'):
                shutil.copytree(root / part, Path(tmp) / name / part)
        for client in ('phpredis', 'predis'):
            env['REDIS_CLIENT'] = client
            names = list(candidates)
            orders = [names[i:] + names[:i] for i in range(3)]
            orders += [list(reversed(order)) for order in orders]
            for rep, order in enumerate(orders[:args.reps]):
                for name in order:
                    source = Path(tmp) / name
                    command = ['taskset', '-c', str(args.cpu), 'php', '-d', 'memory_limit=512M', '-d',
                               'opcache.enable_cli=0', Path(__file__).with_name('inspection.php'),
                               args.horizon, source, str(args.jobs), bench / 'Fixtures.php']
                    output = subprocess.check_output(command, text=True, env=env)
                    rows = [json.loads(line) for line in output.splitlines()]
                    if len(rows) != 2 or {r['sealed'] for r in rows} != {True, False}:
                        raise ValueError('Incomplete measurements')
                    for row in rows:
                        row.update(repeat=rep + 1, version=name, source=performance.fingerprint(source))
                        print(json.dumps(row), file=out, flush=True)
    rows = list(map(json.loads, args.output.read_text().splitlines()))
    for client in ('phpredis','predis'):
        for sealed in (False,True):
            for version in candidates:
                samples = [row for row in rows if (client,sealed,version)==(row['client'],row['sealed'],row['version'])]
                print(client, sealed, version, *(round(median(row[k] for row in samples)/unit, 2)
                      for k,unit in [('peak',1048576),('held',1048576),('spent',1000),('elapsed',1000)]))

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('horizon', 'baseline','previous','candidate','output'):
        parser.add_argument(name, type=lambda p: Path(p).resolve())
    parser.add_argument('--jobs', type=int, default=100)
    parser.add_argument('--reps', type=int, choices=(1,6), default=6)
    parser.add_argument('--cpu', type=int, default=1)
    run(parser.parse_args())
