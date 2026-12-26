#!/usr/bin/env python3
"""Measure app and replica bytes for complete Horizon jobs. Flushes an isolated Redis pair."""
import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance as bench

REFERENCES = {
    'v0.3.0': '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989',
    '7f55613': '565279d09457649024e385e6c466db27f8c90702328ed98816f429c6c5657d36',
    '1cdf5da': '6b809399f71b1bbe880c24d6fff99e5b30327eef2aa110e806883ac79f739045',
}
PACKED = '1cdf5da-IQ3'
PHASES = ('enqueue', 'drain', 'dashboard')
JOBS = 100


def plan():
    for kind, size in [('catalog', 256), ('catalog', 65536), ('mixed', 65536)]:
        for encrypted in (False, True):
            versions = list(REFERENCES) + ([PACKED] if encrypted else [])
            for i in range(len(versions)):
                for version in versions[i:] + versions[:i]:
                    yield kind, size, encrypted, i + 1, version


def prepare(source, path, expected, immediate=False):
    script, digest = bench.snapshot(source, path)
    if digest != expected:
        raise ValueError('Unexpected source fingerprint')
    subprocess.run(['patch', '--batch', '-p0', '-i', bench.HERE / 'due.patch'], cwd=script.parent, check=True)
    shutil.copy(bench.HERE / 'replication.php', script.parent)
    php = script.read_text()
    if immediate:
        dispatch = '$inspect || $retry ? $queue->push($jobs[$i]) : $queue->later(0, $jobs[$i])'
        if php.count(dispatch) != 1 or php.count("'MR1'") != 1:
            raise ValueError('Unexpected delayed job fixture')
        php = php.replace(dispatch, '$queue->push($jobs[$i])').replace("'MR1'", "'R1'")
    php = php.replace('$port !== 16419', '$port !== 16436')
    php = php.replace("config(['id-queue.dashboard' => true]);",
                      "config(['id-queue.dashboard' => true, 'id-queue.dashboard_timestamps' => getenv('BENCH_TRIM') !== '1']);")
    php = php.replace("'compress_encrypted' => true,", "'compress_encrypted' => true, "
                      "'compact_metadata' => getenv('BENCH_METADATA') === '1', "
                      "'notify' => getenv('BENCH_QUIET') !== '1', "
                      "'pack_encrypted' => getenv('BENCH_PACK') === '1', "
                      "'sparse_attempts' => getenv('BENCH_SPARSE') === '1',")
    # Check both process IDs and replication topology before the harness clears any data.
    i = php.index("if (! $client->rawCommand('SCRIPT'")
    php = php[:i] + "require __DIR__.'/replication.php';\n$links = new ReplicationMeter($client);\n" + php[i:]
    i = php.index('$actual = Codec::compression($bytes);')
    php = php[:i] + """$positional = ord($bytes[2]) === 4;
    if ($positional !== (getenv('BENCH_METADATA') === '1')
        || (($positional ? ord($bytes[12]) & 3 : ord($bytes[2])) === 3) !== (getenv('BENCH_PACK') === '1')) {
        throw new RuntimeException('Unexpected packing decision');
    }
    """ + php[i:]
    script.write_text(php[:php.index('$meter = new RedisMeter(')] + """$links->start();
$enqueue = $links->measure(fn () => $push($n));
if (getenv('BENCH_IMMEDIATE') === '1' && ($redis->llen($key) !== $n
    || $redis->llen($key.':notify') !== (getenv('BENCH_QUIET') === '1' ? 0 : $n))) {
    throw new RuntimeException('Unexpected immediate job or notification count');
}
if ($redis->hlen($key.':attempts') !== (getenv('BENCH_SPARSE') === '1' ? 0 : $n)) {
    throw new RuntimeException('Unexpected initial attempt counts');
}
$drain = $links->measure(fn () => $drainJobs($n));
$verify($n);
foreach (['created_at', 'updated_at'] as $field) {
    if ($client->hExists('bench:horizon:'.$ids[0], $field) !== (getenv('BENCH_TRIM') !== '1')) {
        throw new RuntimeException('Unexpected timestamp fields');
    }
}
$dashboard = $links->measure($readDashboard);
$readDashboard(true);
$links->verify($ids);
echo json_encode(compact('mode', 'batch', 'retry', 'kind', 'size', 'encrypted', 'repeat', 'n',
    'codec', 'compressed', 'monitored', 'transport', 'enqueue', 'drain', 'dashboard'), JSON_THROW_ON_ERROR).PHP_EOL;
""")
    return script, digest


def run(args):
    root = args.horizon.resolve()
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'ID_QUEUE_', 'BENCH_'))}
    env.update(REDIS_CLIENT='phpredis', REDIS_PORT='16436', BENCH_DISPOSABLE_REDIS_PORT='16436',
               BENCH_REDIS_ID=args.primary_id, BENCH_REPLICA_ID=args.replica_id, BENCH_DRIVER='horizon-id',
               BENCH_RETRY='0', BENCH_BATCH='100', BENCH_TAGS='0', BENCH_IMMEDIATE=str(int(args.immediate)))
    with TemporaryDirectory() as tmp, args.raw.open('x') as out:
        versions = tuple(REFERENCES)[:-1] if args.notifications else REFERENCES
        sources = zip(versions, (args.release, args.prior, args.current), strict=True)
        copies = {v: prepare(src, Path(tmp) / v, REFERENCES[v], args.immediate) for v, src in sources}
        if args.notifications:
            copies['quiet'] = copies['default']
        copies[PACKED] = copies[next(reversed(REFERENCES))]
        for kind, size, encrypted, repeat, version in plan():
            script, digest = copies[version]
            env.update(BENCH_PACK=str(int(version == PACKED)), BENCH_ENCRYPTED=str(int(encrypted)),
                       BENCH_METADATA=str(int(version in ('compact', 'both'))),
                       BENCH_QUIET=str(int(version in ('quiet', 'quiet-IQ3'))),
                       BENCH_TRIM=str(int(version in ('trimmed', 'trimmed-IQ3'))),
                       BENCH_SPARSE=str(int(version in ('sparse', 'sparse-IQ3'))))
            pin = [] if args.cpu is None else ['taskset', '-c', str(args.cpu)]
            cmd = [*pin, 'php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root, '16436', 'zstd',
                   kind, str(size), str(JOBS), str(repeat)]
            output = subprocess.check_output(cmd, text=True, env=env)
            if not output.startswith('{'):
                raise RuntimeError(output[:800])
            row = json.loads(output)
            if args.immediate:
                row['immediate'] = True
            row.update(version=version, source_sha256=digest, cpu=args.cpu)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(kind, size, encrypted, repeat, version, flush=True)


def summarize(args):
    groups = defaultdict(list)
    fields = ('kind', 'size', 'encrypted', 'repeat', 'version')
    with args.raw.open() as f:
        for case, row in zip(plan(), map(json.loads, f), strict=True):
            version = row['version']
            source = REFERENCES[next(reversed(REFERENCES)) if version == PACKED else version]
            if (tuple(row[k] for k in fields) != case or row['n'] != JOBS or row['source_sha256'] != source
                    or row.get('immediate', False) is not args.immediate
                    or row['compressed'] != (0 if row['size'] == 256 else JOBS) or row['codec'] != 'zstd'
                    or row['mode'] != 'horizon-id' or row['transport'] != 'phpredis'
                    or row['batch'] != JOBS or row['retry'] or row['monitored']):
                raise ValueError(f'Unexpected sample for {case}')
            sample = {}
            for metric in ('client_B', 'replication_B'):
                values = [row[p][metric] for p in PHASES]
                if min(values) < 0 or min(values[:2]) <= 0 or (metric == 'client_B' and not values[2]):
                    raise ValueError('Invalid byte counters')
                sample[metric] = sum(values) / JOBS
                for phase, value in zip(PHASES, values):
                    sample[f'{phase}_{metric}'] = value / JOBS
            groups[(*case[:3], version)].append(sample)
    rows = []
    for key, samples in groups.items():
        row = dict(zip(('kind', 'size', 'encrypted', 'version'), key), jobs=len(samples) * JOBS)
        for metric in samples[0]:
            value = median(r[metric] for r in samples)
            row[metric] = round(value, 3)
            if metric in ('client_B', 'replication_B'):
                for version in REFERENCES:
                    base = median(r[metric] for r in groups[(*key[:3], version)])
                    row[f'{metric}_vs_{version}_pct'] = round(100 * (value / base - 1), 3)
        rows.append(row)
    with args.csv.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
    print(sum(row['jobs'] for row in rows), 'verified jobs')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--release', type=Path)
    parser.add_argument('--prior', type=Path)
    parser.add_argument('--current', type=Path)
    parser.add_argument('--primary-id')
    parser.add_argument('--replica-id')
    parser.add_argument('--immediate', action='store_true', help='Dispatch ready jobs instead of later(0)')
    affinity = parser.add_mutually_exclusive_group()
    affinity.add_argument('--cpu', type=int, default=2)
    affinity.add_argument('--unpinned', dest='cpu', action='store_const', const=None)
    comparison = parser.add_mutually_exclusive_group()
    comparison.add_argument('--candidate-sha256', help='Compare this fingerprint against v0.3.0 and 497c9e1')
    comparison.add_argument('--counters', action='store_true', help='Compare sparse attempts with v0.3.0 and c5ff423')
    comparison.add_argument('--history', action='store_true', help='Compare raw timestamps with v0.3.0 and 9d94d09')
    comparison.add_argument('--delivery', action='store_true', help='Compare default settings with v0.3.0 and 1be184a')
    comparison.add_argument('--notifications', action='store_true', help='Compare wake-up lists with v0.3.0 and 372a675')
    comparison.add_argument('--metadata', action='store_true', help='Compare IQ4 with v0.3.0 and ef62427')
    args = parser.parse_args()
    if args.metadata:
        from counters import METADATA
        REFERENCES = {v: METADATA[v] for v in ('v0.3.0', 'ef62427', 'compact')}
        PACKED = 'both'
    if args.notifications:
        from counters import NOTIFICATIONS
        REFERENCES = {v: NOTIFICATIONS[v] for v in ('v0.3.0', '372a675', 'default', 'quiet')}
        PACKED = 'quiet-IQ3'
    if args.delivery:
        from counters import DELIVERY
        REFERENCES = DELIVERY
        PACKED = 'delivery-IQ3'
    if args.history:
        from counters import HISTORY
        REFERENCES = {'v0.3.0': HISTORY['v0.3.0'], '9d94d09': HISTORY['9d94d09'], 'trimmed': HISTORY['default']}
        PACKED = 'trimmed-IQ3'
    if args.counters:
        from counters import SOURCES
        REFERENCES = {'v0.3.0': SOURCES['v0.3.0'], 'c5ff423': SOURCES['c5ff423'], 'sparse': SOURCES['dense']}
        PACKED = 'sparse-IQ3'
    if args.candidate_sha256 is not None:
        if len(args.candidate_sha256) != 64 or any(c not in '0123456789abcdef' for c in args.candidate_sha256):
            parser.error('Expected a lowercase SHA-256 fingerprint')
        REFERENCES = {
            'v0.3.0': REFERENCES['v0.3.0'],
            '497c9e1': '18e8096c5640910d2694d0a9abd9f2ac04cf0cc6e3cd8a6ac451693ba64a0b21',
            'candidate': args.candidate_sha256,
        }
        PACKED = 'candidate-IQ3'
    if args.horizon:
        if not all((args.release, args.prior, args.current, args.primary_id, args.replica_id)):
            parser.error('Provide all three sources and both disposable run IDs')
        run(args)
    summarize(args)
