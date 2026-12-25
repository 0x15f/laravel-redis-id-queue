#!/usr/bin/env python3
"""Measure encrypted commands on a fresh Redis instance. Requires Linux Docker."""
import itertools
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

here = Path(__file__).resolve().parent
root, output = sys.argv[1:]
port = '16386'
image = 'redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2'
variants = [('stock', 'stock', False), ('id', 'zstd', False), ('zstd', 'zstd', True)]
env = dict(os.environ, REDIS_PORT=port, BENCH_DISPOSABLE_REDIS_PORT=port, BENCH_TAGS='0')
for name in ['REDIS_URL', 'REDIS_USERNAME', 'REDIS_PASSWORD', 'REDISCLI_AUTH', 'ID_QUEUE_MODE']:
    env.pop(name, None)

with TemporaryDirectory() as tmp, open(output, 'x') as out:
    bench = Path(tmp) / 'benchmarks'
    bench.mkdir()
    for name in ['horizon.php', 'Fixtures.php', 'RedisMeter.php']:
        shutil.copy(here / name, bench)
    shutil.copytree(here.parent / 'src', bench.parent / 'src')
    shutil.copytree(here.parent / 'config', bench.parent / 'config')
    subprocess.run(['patch', '--batch', '-p0', '-i', here / 'encrypted.patch'], cwd=bench, check=True)
    cid = subprocess.check_output([
        'docker', 'run', '--rm', '-d', '--network', 'host', image, 'redis-server',
        '--bind', '127.0.0.1', '--port', port, '--unixsocket', '/tmp/bench.sock', '--save', '', '--appendonly', 'no',
    ], text=True).strip()
    try:
        for _ in range(50):
            info = subprocess.run(['docker', 'exec', cid, 'redis-cli', '-s', '/tmp/bench.sock', 'info', 'server'],
                                  text=True, capture_output=True)
            details = dict(line.split(':', 1) for line in info.stdout.splitlines() if ':' in line)
            if info.returncode == 0 and details.get('process_id') == '1' and 'run_id' in details:
                env['BENCH_REDIS_ID'] = details['run_id']
                break
            time.sleep(0.1)
        else:
            sys.exit('Cannot verify disposable Redis process')
        for repeat, order in enumerate(itertools.permutations(variants), 1):
            for size in (256, 4096, 65536):
                for label, codec, enabled in order:
                    env['BENCH_COMPRESS_ENCRYPTED'] = str(int(enabled))
                    cmd = ['php', '-d', 'memory_limit=512M', '-d',
                           f'auto_prepend_file={root}/vendor/autoload.php', bench / 'horizon.php', root, port,
                           codec, 'catalog', str(size), '180', str(repeat)]
                    raw = subprocess.check_output(cmd, text=True, env=env)
                    if not raw.startswith("{"):
                        raise RuntimeError(raw[:600])
                    batch = json.loads(raw)
                    if batch['enabled'] != enabled or batch['codec'] != codec or batch['monitored']:
                        raise RuntimeError('Unexpected benchmark mode')
                    if batch['compressed'] != (180 if enabled and size >= 4096 else 0):
                        raise RuntimeError('Unexpected number of encrypted frames')
                    batch['codec'] = label
                    print(json.dumps(batch, separators=(',', ':')), file=out, flush=True)
                    print(repeat, size, label, flush=True)
    finally:
        subprocess.run(['docker', 'rm', '-f', cid], check=True)
