"""Compare the per-key Redis footprint of small catalog jobs on an isolated loopback instance."""
import json
import os
from pathlib import Path
import subprocess
import sys
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance


def main(horizon, baseline, output, client='predis'):
    if client not in ('phpredis', 'predis'):
        raise ValueError('Expected phpredis or predis')
    performance.PORT = '16386'
    here = Path(__file__).resolve().parent
    env = dict(os.environ, REDIS_CLIENT=client, REDIS_PORT=performance.PORT,
               BENCH_DISPOSABLE_REDIS_PORT=performance.PORT, BENCH_TAGS='0', BENCH_ENCRYPTED='0')
    for key in list(env):
        if key in ('REDIS_URL', 'REDIS_USERNAME', 'REDIS_PASSWORD', 'REDISCLI_AUTH') or key.startswith('ID_QUEUE_'):
            del env[key]
    if (baseline / 'VERSION').read_text().strip() != '0.3.0':
        raise RuntimeError('Expected the v0.3.0 baseline')
    variants = {'baseline': baseline, 'package': performance.HERE.parent}
    results = {label: [] for label in variants}
    with TemporaryDirectory() as tmp, output.open('x') as out, performance.disposable_redis(None) as run_id:
        env['BENCH_REDIS_ID'] = run_id
        scripts = {}
        for label, source in variants.items():
            script, _ = performance.snapshot(source, Path(tmp) / label)
            subprocess.run(['patch', '--batch', '-p0', '-i', here / 'memory.patch'], cwd=script.parent, check=True)
            scripts[label] = script
        for repeat in range(1, 7):
            for label in (variants if repeat % 2 else reversed(variants)):
                cmd = ['php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                       '-d', f'auto_prepend_file={horizon}/vendor/autoload.php', scripts[label],
                       horizon, performance.PORT, 'zstd', 'catalog', '256', '150', str(repeat)]
                run = subprocess.run(cmd, env=env, capture_output=True, text=True)
                if run.returncode:
                    raise RuntimeError(run.stdout + run.stderr)
                row = json.loads(run.stdout)
                samples = [json.loads(line) for line in run.stderr.splitlines()]
                if row['compressed'] != 0 or len(samples) != 3 or samples[0][2] != 0:
                    raise RuntimeError('Unexpected benchmark state')
                results[label].append(samples)
                print(json.dumps([label, repeat, samples]), file=out, flush=True)
    for label, samples in results.items():
        for stage in (1, 2):
            print(label, samples[0][stage][0], round(median(s[stage][2] for s in samples) / 150, 2), 'B/job')


if __name__ == '__main__':
    main(*(Path(value).resolve() for value in sys.argv[1:4]), *sys.argv[4:])
