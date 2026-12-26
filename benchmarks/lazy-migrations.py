#!/usr/bin/env python3
"""Measure delayed Horizon batches with only Horizon's own JobsMigrated listener."""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from importlib import import_module
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import counters
import performance

fixture = import_module('delayed-push')
N, PORT, FIELDS = fixture.N, fixture.PORT, fixture.FIELDS
SOURCES = {
    'v0.3.0': fixture.SOURCES['v0.3.0'],
    'previous': fixture.SOURCES['candidate'],  # d948c42
    'candidate': '142a0a7ffdd0e48c9f17ece137b2b5fa9fe75f274314d2aa194c669d2538dd0b',
}
VERSIONS = (*SOURCES, 'previous-tuned', 'candidate-tuned')
CASES = [case for case in fixture.CASES if case[0] and case[1] != 'monitored']


def plan(immediate):
    versions = tuple(SOURCES) if immediate else VERSIONS
    cases = [case for case in fixture.CASES if not case[0]] if immediate else CASES
    for i in range(len(versions)):
        for client in ('phpredis', 'predis'):
            for case in cases:
                for encrypted in (False, True):
                    for offset in ((0, 1, 2) if immediate else (0, 1, 4, 2, 3)):
                        yield (client, *case, encrypted), i + 1, versions[(i + offset) % len(versions)]


def prepare(source, target, version, immediate):
    # Keep the previous benchmark's checks for job hashes, distinct execution,
    # scheduling, pending frame equality, dashboard reads, metrics and timers.
    script = fixture.prepare(source, target, version, fingerprints=SOURCES)

    # An observer on JobsMigrated would force the eager path. Check the stock
    # listener's effect instead. It adds delay=0 to each previously pending hash.
    edits = {
        "'compress_encrypted' => true,": """'compress_encrypted' => true,
    'lazy_migrations' => getenv('BENCH_MIGRATIONS') === '1',""",
        r"""$app['events']->listen(\Laravel\Horizon\Events\JobsMigrated::class, function ($event) use (&$events) {
    foreach ($event->payloads as $job) {
        $events[$job->id()] = ($events[$job->id()] ?? '').'M';
    }
});""": r"""$migration = \Laravel\Horizon\Events\JobsMigrated::class;
if (($app['events']->getRawListeners()[$migration] ?? []) !== [\Laravel\Horizon\Listeners\MarkJobsAsMigrated::class]
    || count($app['events']->getListeners($migration)) !== 1) {
    throw new RuntimeException('Expected only the stock Horizon migration listener');
}
$lazy_migrations = $queue->getConfig()['lazy_migrations'] ?? false;
$eligible = $lazy_migrations && \IdQueue\MigrationPayload::eligible($app);""",
        "foreach ($redis->hvals($key.':bodies') as $frame) {": """$history = app('redis')->connection('horizon');
if ($redis->hlen($key.':bodies') !== $n || $history->zcard('pending_jobs') !== $n) {
    throw new RuntimeException('Incorrect delayed bodies or pending index count');
}
foreach ($redis->hvals($key.':bodies') as $frame) {""",
        "if ($stored['delay'] !== ($delayed ? 0 : null)": """if ($history->hexists($stored['id'], 'delay')
        || $history->hget($stored['id'], 'status') !== 'pending'
        || $stored['delay'] !== ($delayed ? 0 : null)""",
        """$verify($n);
foreach ($ids as $id) {
    if (($events[$id] ?? null) !== ($delayed ? 'MR1' : 'R1')) {""": """$verify($n);
$attempts = count($events);
foreach ($ids as $id) {
    if (($events[$id] ?? null) !== 'R1'
        || $history->hget($id, 'delay') !== '0'
        || $history->hget($id, 'iq_attempts') !== '1'
        || ! is_numeric($history->hget($id, 'reserved_at'))) {""",
        "echo json_encode(compact('delayed',":
            "echo json_encode(compact('lazy_migrations', 'eligible', 'attempts', 'delayed',",
    }
    text = script.read_text()
    for marker, replacement in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Missing or ambiguous hook: ' + marker)
        text = text.replace(marker, replacement)
    if immediate:
        marker = "$history->hget($id, 'delay') !== '0'"
        if text.count(marker) != 1:
            raise ValueError('Missing delay check')
        text = text.replace(marker, "$history->hexists($id, 'delay')")
    script.write_text(text)
    return script


def validate(row, expected):
    case, repeat, version = expected
    client, _, tags, _, size, _ = case
    build = version.removesuffix('-tuned')
    tuned = build != version
    baseline = build == 'v0.3.0'
    calls = 2 * N if baseline else N
    scripts = (0, calls) if baseline and client == 'predis' else (calls, 0)
    if (tuple(row[k] for k in FIELDS) != case or row['version'] != version or row['repeat'] != repeat
            or row['source_sha256'] != SOURCES[build] or row['codec'] != 'zstd'
            or row['n'] != N or row['completed'] != N or row['attempts'] != N
            or row['repository'] != r'IdQueue\DashboardRepository'
            or row['tagged'] != (tags != 'tagless') or row['monitored'] or row['monitored_jobs'] != 0
            or row['inline_push'] == baseline or row['lazy'] != tuned or row['inline_metrics'] != tuned
            or row['lazy_migrations'] != (build == 'candidate') or row['eligible'] != row['lazy_migrations']
            or row['job_throughput'] != N or row['queue_throughput'] != N
            or row['compressed'] != (0 if size == 256 else N)
            or (row['enqueue_evalsha'], row['enqueue_eval']) != scripts):
        raise ValueError(f'Unexpected sample {expected}: { {k:v for k,v in row.items() if type(v) in (int,bool,str)} }')
    counters.check_frames(dict(row, version='current-both' if tuned else version), True, True)
    before, queued, retained = row['memory']
    index = counters.KEY + (':delayed' if row['delayed'] else '')
    if ([before[0], queued[0], retained[0]] != ['before', 'queued', 'retained']
            or index not in queued[1] or index in retained[1] or 'record' not in retained[1]
            or any(sum((x[1] or {}).values()) != x[2] for x in row['memory'])):
        raise ValueError('Unexpected queued or retained memory')


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT=PORT, BENCH_DISPOSABLE_REDIS_PORT=PORT, BENCH_REDIS_ID=args.run_id,
               BENCH_TAGS='0', BENCH_DELAY='0' if args.immediate else '1')
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp:
        trees = {'v0.3.0': args.baseline, 'previous': args.previous, 'candidate': performance.HERE.parent}
        scripts = {v: prepare(source, Path(tmp) / v, v, args.immediate) for v, source in trees.items()}
        with args.raw.open('x') as out:
            for expected in plan(args.immediate):
                case, repeat, version = expected
                client, _, tags, kind, size, encrypted = case
                build = version.removesuffix('-tuned')
                tuned = str(int(build != version))
                env.update(REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)),
                           BENCH_JOB_TAGGED=str(int(tags != 'tagless')), BENCH_INLINE_PUSH=str(int(build != 'v0.3.0')),
                           BENCH_MIGRATIONS=str(int(build == 'candidate')),
                           BENCH_TUNED=tuned, BENCH_INLINE=tuned, BENCH_COMPACT=tuned, BENCH_PACKED=tuned, BENCH_TRIM=tuned)
                cmd = ['php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                       '-d', f'auto_prepend_file={root}/vendor/autoload.php', scripts[build], root, PORT,
                       'zstd', kind, str(size), str(N), str(repeat)]
                result = subprocess.run(cmd, env=env, text=True, capture_output=True)
                if result.returncode or not result.stdout.startswith('{'):
                    raise RuntimeError(result.stdout + result.stderr)
                row = json.loads(result.stdout)
                row.update(version=version, tags=tags, source_sha256=SOURCES[build],
                           memory=[json.loads(line) for line in result.stderr.splitlines()])
                validate(row, expected)
                print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
                print(*expected, flush=True)


def summarize(args):
    groups = defaultdict(list)
    with args.raw.open() as raw:
        for expected, row in zip(plan(args.immediate), map(json.loads, raw), strict=True):
            validate(row, expected)
            case, _, version = expected
            m = performance.measure(row)
            before, queued, retained = row['memory']
            a, b = row['enqueue'], row['drain']
            m.update(enqueue_php_us=a['php_cpu_us']/N, enqueue_redis_us=a['redis']['cpu_us']/N,
                     enqueue_extra_B=a['php_extra_bytes'], worker_extra_B=b['php_extra_bytes'],
                     worker_php_us=b['php_cpu_us']/N, worker_redis_us=b['redis']['cpu_us']/N,
                     worker_in_B=b['redis']['in_bytes']/N, worker_out_B=b['redis']['out_bytes']/N,
                     scripts=(row['enqueue_evalsha'] + row['enqueue_eval'])/N,
                     worker_scripts=(row['drain_evalsha'] + row['drain_eval'])/N,
                     queued_B=(queued[2]-before[2])/N, retained_B=(retained[2]-before[2])/N)
            groups[(*case, version)].append(m)
    output = []
    for key, samples in groups.items():
        item = dict(zip((*FIELDS, 'version'), key, strict=True))
        item.update(jobs=N * len(samples), attempts=N * len(samples))
        item.update({k: round(median(s[k] for s in samples), 4) for k in samples[0]})
        output.append(item)
    with args.csv.open('x') as out:
        writer = csv.DictWriter(out, fieldnames=list(output[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(output)
    print(sum(r['jobs'] for r in output), 'verified jobs and', sum(r['attempts'] for r in output), 'attempts')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--immediate', action='store_true', help='Measure the immediate control group in three rotations')
    parser.add_argument('--run-id', help='Disposable Redis run ID on 127.0.0.1:16386. Clears DB 0 and scripts.')
    args = parser.parse_args()
    if any((args.horizon, args.baseline, args.previous, args.run_id)):
        if not (args.horizon and args.baseline and args.previous and re.fullmatch('[0-9a-f]{40}', args.run_id or '')):
            parser.error('New measurements require --horizon, --baseline, --previous and --run-id')
        run(args)
    summarize(args)
