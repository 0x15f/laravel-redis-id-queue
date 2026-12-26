#!/usr/bin/env python3
"""Measure queue and Horizon keys before and after delivery. Flushes a dedicated Redis on port 16386."""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
from collections import defaultdict
from itertools import permutations
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
import performance

SOURCES = {
    'v0.3.0': '97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989',
    'c5ff423': '4818aab92b206132c4dce2b68ea599141460ef458b13b2d04b42a0fbc46f0cee',
    'dense': '7ee378db03069cf9a23593c7ed6f00959ef3b90bede2f5f7d655fb0bce436888',
}
CASES = [('catalog', 256, 150), ('catalog', 256, 650), ('catalog', 4096, 150), ('mixed', 65536, 60)]
VERSIONS = (*SOURCES, 'sparse')
HISTORY = {
    'v0.3.0': SOURCES['v0.3.0'],
    '9d94d09': SOURCES['dense'],
    'default': '8a92723136053396379a6bd170399fc7e3d66e15a02194341c5bbe2095c4f47f',
}
DELIVERY = {
    'v0.3.0': SOURCES['v0.3.0'],
    '1be184a': HISTORY['default'],
    'delivery': '14c941af26d60e3f1b663b8197393a0611d5c723db385c36371a4fa96f8023ff',
}
NOTIFICATIONS = {
    'v0.3.0': SOURCES['v0.3.0'],
    '1be184a': DELIVERY['1be184a'],
    '372a675': DELIVERY['delivery'],
    'default': '66bae169e3a0338e691db135e2c8ecc54856b2119da591cc050b067f8e28a2f1',
}
NOTIFICATIONS['quiet'] = NOTIFICATIONS['default']
METADATA = {
    'v0.3.0': SOURCES['v0.3.0'],
    'ef62427': NOTIFICATIONS['default'],
    'compact': '75dc23cb8c1e56136b6d2c6e1fb6435d90113c24158b45298f64397374caf7ed',
}
METADATA['packed'] = METADATA['both'] = METADATA['compact']
DISPATCH = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': METADATA['compact'],
    'current': '2f6a3f5e5441286257a94ee4e850d31ca284e00c488d9227fba1a28665a0878e',
}
DISPATCH['previous-both'] = DISPATCH['previous']
DISPATCH['current-both'] = DISPATCH['current']
ATTRIBUTES = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': DISPATCH['current'],
    'current': 'f89ef1d29fc0d1469dcaf78ae9b4b6c8ce2a5e7282597a1d2539ebe9e549a3ae',
}
ATTRIBUTES['previous-both'] = ATTRIBUTES['previous']
ATTRIBUTES['current-both'] = ATTRIBUTES['current']
COMPLETION = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': ATTRIBUTES['current'],
    'current': 'f213231701aa0aef994c236bc4e1c1aa87ad91c2892fa65e48d51c449fa06182',
}
COMPLETION['previous-both'] = COMPLETION['previous']
COMPLETION['current-both'] = COMPLETION['current']
METRICS = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': COMPLETION['current'],
    'current': '7262da1c114cbea404f3ea66cd834d4042754e23dc399cebbc4d154bb236a576',
}
METRICS['previous-both'] = METRICS['previous']
METRICS['current-both'] = METRICS['current']
DISPATCH_JSON = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': METRICS['current'],
    'current': 'ccdbd46d1a1e95e847c5e9ddeaf2ed4fa5cda8fa8b7cc372ded9a737b668bdf7',
}
DISPATCH_JSON['previous-both'] = DISPATCH_JSON['previous']
DISPATCH_JSON['current-both'] = DISPATCH_JSON['current']
INLINE_PUSH = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': DISPATCH_JSON['current'],
    'current': 'dffb6d43a5741063a9162ea768102be6f1886ee9368a811b4410a09c92be7429',
}
INLINE_PUSH['previous-both'] = INLINE_PUSH['previous']
INLINE_PUSH['current-both'] = INLINE_PUSH['current']
LAZY_DISPATCH = {
    'v0.3.0': SOURCES['v0.3.0'],
    'previous': INLINE_PUSH['current'],
    'current': '6358a36a5995474eae5264cb99cc478fe135627799e9c5f3c43337264ff64dc7',
}
LAZY_DISPATCH['previous-both'] = LAZY_DISPATCH['previous']
LAZY_DISPATCH['current-both'] = LAZY_DISPATCH['current']
TAGLESS_CASE = ('catalog', 4096, 85, False)
LAZY_TAGLESS = [TAGLESS_CASE, ('catalog', 65536, 30, False), ('mixed', 262144, 10, False)]
LAZY_REPEAT = [('phpredis', 65536, 150, False), ('predis', 65536, 150, False), ('predis', 256, 300, True)]
LAZY_CASES = [('catalog', 256, 80, False), ('mixed', 65536, 25, False),
              ('catalog', 65536, 20, True), *LAZY_TAGLESS]
LARGE_TAGLESS_CASES = [('catalog', 65536, 60, False), ('mixed', 262144, 20, False)]
PUSH_TAGLESS_CASE = ('catalog', 65536, 45, False)
HISTORY_CASES = [
    ('catalog', 256, 150, False),
    ('catalog', 4096, 100, False),
    ('mixed', 65536, 60, False),
    ('catalog', 4096, 125, True),
]
KEY = 'bench:queue:idq:{default}'


def plan(args):
    versions = (*HISTORY, 'trimmed') if args.history else VERSIONS
    cases = HISTORY_CASES if args.sources is not SOURCES else [(*case, False) for case in CASES]
    if args.completion:
        cases = [*cases, TAGLESS_CASE]
    if args.lazy_dispatch:
        cases = LAZY_CASES
    elif args.inline_push:
        cases = [*cases, PUSH_TAGLESS_CASE]
    elif args.dispatch_json:
        cases = [*cases, ('catalog', 65536, 40, False), *LARGE_TAGLESS_CASES]
    if args.notifications or args.metadata or args.dispatch_cost:
        versions = tuple(args.sources)
        orders = [[versions[(pos + i) % 5] for pos in (0, 1, 4, 2, 3)] for i in range(5)]
    elif args.delivery:
        orders = list(permutations(DELIVERY))
    else:
        orders = [[versions[(pos + i) % 4] for pos in (0, 1, 3, 2)] for i in range(4)]
    if args.lazy_dispatch_retest:
        for client, size, count, encrypted in LAZY_REPEAT:
            for repeat, order in enumerate(orders, 1):
                for version in order:
                    yield client, 'catalog', size, count, encrypted, repeat, version, False
        return
    if args.attribute_retest or args.completion_retest:
        for repeat, order in enumerate(orders, 1):
            for version in order:
                size = 256 if args.metrics_small_retest else 4096
                yield 'predis', 'catalog', size, 400, True, repeat, version, False
        return
    for client in ('phpredis', 'predis'):
        for kind, size, count, monitored in cases:
            for encrypted in (False, True):
                for repeat, order in enumerate(orders, 1):
                    for version in order:
                        yield client, kind, size, count, encrypted, repeat, version, monitored


def prepare(source, target, version, sources, *, fingerprints=None):
    script, digest = performance.snapshot(source, target)
    if digest != (sources if fingerprints is None else fingerprints)[version]:
        raise ValueError('Unexpected source for ' + version)
    subprocess.run(['patch', '--batch', '-p0', '-i', performance.HERE / 'memory.patch'],
                   cwd=script.parent, check=True)
    if sources is not SOURCES:
        php = script.read_text().replace("|| $codec !== 'zstd' || $monitored", "|| $codec !== 'zstd'")
        if sources is NOTIFICATIONS and version == 'default':
            hook = "'compress_encrypted' => true,"
            if php.count(hook) != 1:
                raise ValueError('Expected one queue configuration')
            php = php.replace(hook, hook + " 'notify' => getenv('BENCH_QUIET') !== '1',")
        if sources in (METADATA, DISPATCH, ATTRIBUTES, COMPLETION, METRICS, DISPATCH_JSON, INLINE_PUSH, LAZY_DISPATCH):
            # Count the frame versions during the existing untimed replay.
            changes = {
                "'compress_encrypted' => true,": """'compress_encrypted' => true,
    'compact_metadata' => getenv('BENCH_COMPACT') === '1',
    'pack_encrypted' => getenv('BENCH_PACKED') === '1',""",
                '$compressed = 0;': '$compressed = $frame_bytes = 0; $frames = [];',
                '$actual = Codec::compression($bytes);': """$actual = Codec::compression($bytes);
    $frame = ord($bytes[2]);
    $frames[$frame] = ($frames[$frame] ?? 0) + 1;
    $frame_bytes += strlen($bytes);""",
                "'compressed_sample', 'enqueue'": "'compressed_sample', 'frames', 'frame_bytes', 'enqueue'",
            }
            if sources in (DISPATCH, ATTRIBUTES, COMPLETION, METRICS, DISPATCH_JSON, INLINE_PUSH, LAZY_DISPATCH):
                changes.update({
                    '$frames = [];': '$frames = $iq4_modes = [];',
                    '$frame_bytes += strlen($bytes);': """$frame_bytes += strlen($bytes);
    if ($frame === 4) {
        $modeByte = ord($bytes[12]);
        $iq4_modes[$modeByte] = ($iq4_modes[$modeByte] ?? 0) + 1;
    }""",
                    "'frames', 'frame_bytes'": "'frames', 'frame_bytes', 'iq4_modes'",
                })
            if sources in (ATTRIBUTES, COMPLETION, METRICS, DISPATCH_JSON, INLINE_PUSH, LAZY_DISPATCH):
                job = r'class CompressionBenchJob implements \Illuminate\Contracts\Queue\ShouldQueue'
                changes.update({
                    job: r"""#[\Illuminate\Queue\Attributes\Tries(4)]
#[\Illuminate\Queue\Attributes\Timeout(12)]
""" + job,
                    '    public function tags(): array': """    public function __isset(string $name): bool
    {
        return $name === 'maxExceptions';
    }

    public function __get(string $name): ?int
    {
        return $name === 'maxExceptions' ? 2 : null;
    }

    public function tags(): array""",
                    '$iq4_modes = [];': '$iq4_modes = $attributes = [];',
                    "$command = $decoded['data']['command'];": """$command = $decoded['data']['command'];
    $settings = [$decoded['maxTries'], $decoded['timeout'], $decoded['maxExceptions']];
    if ($settings !== [4, 12, 2]) {
        throw new RuntimeException('Incorrect queue or Horizon job settings');
    }
    $keySettings = json_encode($settings, JSON_THROW_ON_ERROR);
    $attributes[$keySettings] = ($attributes[$keySettings] ?? 0) + 1;""",
                    "'iq4_modes', 'enqueue'": "'iq4_modes', 'attributes', 'enqueue'",
                    '            $index++;': """            if ($check && [$payload['maxTries'], $payload['timeout'], $payload['maxExceptions']] !== [4, 12, 2]) {
                throw new RuntimeException('Incorrect completed Horizon job settings');
            }
            $index++;""",
                })
            if sources in (COMPLETION, METRICS, DISPATCH_JSON, INLINE_PUSH, LAZY_DISPATCH):
                # A job can carry a tag while Horizon monitors nothing. Distinguish
                # these jobs from the tagless case, even when both indexes are empty.
                changes.update({
                    'public static bool $monitored': 'public static bool $tagged',
                    'return self::$monitored ?': 'return self::$tagged ?',
                    "$monitored = CompressionBenchJob::$monitored = getenv('BENCH_TAGS') === '1';":
                        """$monitored = getenv('BENCH_TAGS') === '1';
$tagged = CompressionBenchJob::$tagged = getenv('BENCH_JOB_TAGGED') === '1';
$expectedTags = $tagged ? [CompressionBenchJob::TAG] : [];""",
                    "$settings = [$decoded['maxTries']": """if ($decoded['tags'] !== $expectedTags) {
        throw new RuntimeException('Incorrect queued tags');
    }
    $settings = [$decoded['maxTries']""",
                    'use ($repo, &$ids, $expected, $encrypted)': 'use ($repo, &$ids, $expected, $encrypted, $expectedTags)',
                    "if ($check && [$payload['maxTries']": """if ($check && $payload['tags'] !== $expectedTags) {
                throw new RuntimeException('Incorrect completed tags');
            }
            if ($check && [$payload['maxTries']""",
                    '$readDashboard(true);': """$readDashboard(true);
// Check membership outside all timed phases, including the dashboard read.
$members = app('redis')->connection('horizon')->zrange('monitored_jobs', 0, -1);
$monitored_jobs = count($members);
$expectedMembers = $monitored ? $ids : [];
sort($expectedMembers, SORT_STRING);
sort($members, SORT_STRING);
if ($members !== $expectedMembers) {
    throw new RuntimeException('Incorrect Horizon monitored_jobs membership');
}""",
                    "'attributes', 'enqueue'": "'attributes', 'tagged', 'monitored_jobs', 'enqueue'",
                })
            if sources in (METRICS, DISPATCH_JSON, INLINE_PUSH, LAZY_DISPATCH):
                # Both IQ4 and default writers use the same driver snapshot.
                # Check actual script calls so a listener fallback cannot look like a win.
                changes.update({
                    r'$app->register(\IdQueue\ServiceProvider::class);': r"""config(['id-queue.inline_metrics' => getenv('BENCH_INLINE') === '1']);
    $app->register(\IdQueue\ServiceProvider::class);""",
                    '$members = app': r"""$inline_metrics = app(\Laravel\Horizon\Listeners\MarkJobAsComplete::class) instanceof \IdQueue\InlineHorizonCompletion;
$metrics = app(\Laravel\Horizon\Contracts\MetricsRepository::class);
$queue_throughput = $metrics->throughputForQueue('default');
$job_throughput = $metrics->throughputForJob($jobClass);
if ($metrics->measuredQueues() !== ['default'] || $metrics->measuredJobs() !== [$jobClass]) {
    throw new RuntimeException('Missing Horizon metric indexes');
}
$members = app""",
                    "'monitored_jobs', 'enqueue'": """'monitored_jobs', 'inline_metrics', 'queue_throughput',
    'job_throughput', 'drain_evalsha', 'drain_eval', 'enqueue'""",
                })
                counter = r"""$scriptCounts = static function () use ($client): array {
    $info = $client->rawCommand('INFO', 'commandstats');
    if (! is_string($info) || ! preg_match_all('/^cmdstat_(evalsha|eval):calls=(\d+),/m', $info, $rows)) {
        throw new RuntimeException('Missing Redis script counters');
    }
    $calls = array_combine($rows[1], $rows[2]);

    return [(int) ($calls['evalsha'] ?? 0), (int) ($calls['eval'] ?? 0)];
};
"""
                if sources in (DISPATCH_JSON, INLINE_PUSH, LAZY_DISPATCH):
                    changes["'drain_eval', 'enqueue'"] = "'drain_eval', 'enqueue_evalsha', 'enqueue_eval', 'enqueue'"
                    phases = [('enqueue', 'push'), ('drain', 'drainJobs')]
                else:
                    phases = [('drain', 'drainJobs')]
                if sources is LAZY_DISPATCH:
                    changes.update({
                        "'pack_encrypted' => getenv('BENCH_PACKED') === '1',": """'pack_encrypted' => getenv('BENCH_PACKED') === '1',
    'lazy_events' => getenv('BENCH_LAZY_EVENTS') === '1',
    'lazy_dispatch' => getenv('BENCH_LAZY_DISPATCH') === '1',""",
                        # Observe the five warm-up jobs only. Never read the payload
                        # property or leave a benchmark listener in the timed phases.
                        '$push(5);': r"""$lazy_events = $queue->getConfig()['lazy_events'] ?? false;
$lazy_dispatch = $queue->getConfig()['lazy_dispatch'] ?? false;
$events = app('events');
$classes = [\Illuminate\Queue\Events\JobQueueing::class, \Illuminate\Queue\Events\JobQueued::class];
$warm_events = [];
foreach ($classes as $class) {
    if (PHP_VERSION_ID < 80400 || $events->hasListeners($class)) {
        throw new RuntimeException('Use PHP 8.4+ and an isolated Laravel queue dispatcher');
    }
    $events->listen($class, static function ($event) use (&$warm_events) {
        $warm_events[] = [$event::class, (new ReflectionClass($event))->isUninitializedLazyObject($event)];
    });
}
$push(5);
foreach ($classes as $class) {
    $events->forget($class);
}""",
                        "'enqueue_eval', 'enqueue'": "'enqueue_eval', 'lazy_events', 'lazy_dispatch', 'warm_events', 'enqueue'",
                    })
                if sources is INLINE_PUSH:
                    changes.update({
                        "config(['id-queue.inline_metrics'": """config(['id-queue.inline_push' => getenv('BENCH_INLINE_PUSH') === '1']);
    config(['id-queue.inline_metrics'""",
                        '$inline_metrics = app': """$inline_push = config('id-queue.inline_push');
$inline_metrics = app""",
                        "'enqueue_eval', 'enqueue'": "'enqueue_eval', 'inline_push', 'enqueue'",
                        # Preserve only the proof created by this process, never
                        # another trial's key. Keep its absolute expiry unchanged.
                        '$flush = function () use ($client, $tags, $monitored) {': r"""$flush = function (bool $warm = false) use ($client, $tags, $monitored) {
    $preserve = $warm && config('id-queue.inline_push');
    if ($preserve) {
        $keys = $client->keys('bench:horizon:idq:inline:*');
        if (count($keys) !== 1 || ! preg_match('/^bench:horizon:idq:inline:[0-9a-f]{32}$/D', $keys[0])) {
            throw new RuntimeException('Expected one inline push proof after warm-up');
        }
        $proof = $keys[0];
        $dump = $client->rawCommand('DUMP', $proof);
        $deadline = $client->rawCommand('PEXPIRETIME', $proof);
        if (! is_string($dump) || ! is_int($deadline) || $client->pttl($proof) <= 0) {
            throw new RuntimeException('Missing or expired inline push proof');
        }
    }""",
                        '    if ($monitored) {': """    if ($preserve) {
        if (! $client->rawCommand('RESTORE', $proof, $deadline, $dump, 'ABSTTL')
            || $client->rawCommand('PEXPIRETIME', $proof) !== $deadline) {
            throw new RuntimeException('Failed to retain the original inline push proof and expiry');
        }
    }
    if ($monitored) {""",
                        '$flush();\n$push(5);': '$flush(true);\n$push(5);',
                        '$flush();\ngc_collect_cycles();': '$flush(true);\ngc_collect_cycles();',
                    })
                for phase, action in phases:
                    call = f'${phase} = measure($meter, fn () => ${action}($n));'
                    changes[call] = counter + f"""[$beforeSha, $beforeEval] = $scriptCounts();
{call}
[$afterSha, $afterEval] = $scriptCounts();
${phase}_evalsha = $afterSha - $beforeSha;
${phase}_eval = $afterEval - $beforeEval;"""
                    counter = ''
            for marker, replacement in changes.items():
                if php.count(marker) != 1:
                    raise ValueError('Expected one metadata benchmark hook for ' + marker)
                php = php.replace(marker, replacement)
        php = php.replace("config(['id-queue.dashboard' => true]);",
                          "config(['id-queue.dashboard' => true, 'id-queue.dashboard_timestamps' => getenv('BENCH_TRIM') !== '1']);")
        for stage in ('queued', 'retained'):
            marker = f"sample($client, '{stage}');"
            php = php.replace(marker, marker + """
foreach (['created_at', 'updated_at'] as $field) {
    if ($client->hExists('bench:horizon:'.$ids[0], $field) !== (getenv('BENCH_TRIM') !== '1')) {
        throw new RuntimeException('Unexpected raw timestamp layout');
    }
}
""")
        script.write_text(php)
    elif version == 'dense':
        php = script.read_text()
        hook = "'compress_encrypted' => true,"
        if php.count(hook) != 1:
            raise ValueError('Expected one queue configuration')
        script.write_text(php.replace(hook, hook + " 'sparse_attempts' => getenv('BENCH_SPARSE') === '1',"))
    return script, digest


def check_frames(row, dispatch_cost=False, attributes=False):
    if row['version'] == 'current-defaults':
        version = 5
    elif row['version'] in ('compact', 'both', 'previous-both', 'current-both'):
        version = 4
    elif row['encrypted'] and row['version'] == 'packed':
        version = 3
    elif row['encrypted'] and row['size'] != 256:
        version = 2
    else:
        version = 1
    if row['frames'] != {str(version): row['n']} or row['frame_bytes'] <= 12 * row['n']:
        raise ValueError(f"Unexpected {row['version']} frames, expected IQ{version}, got {row['frames']}")
    if dispatch_cost:
        # Horizon layout (4) plus packed ciphertext (3) or a plain command (1).
        modes = {('7' if row['encrypted'] else '5'): row['n']} if version in (4, 5) else []
        field = 'iq5_modes' if version == 5 else 'iq4_modes'
        if row[field] != modes:
            raise ValueError(f"Unexpected {row['version']} {field} counts: {row[field]}")
    if attributes and row.get('attributes') != {'[4,12,2]': row['n']}:
        raise ValueError(f"Unexpected {row['version']} job settings: {row.get('attributes')}")


def is_tagged(args, kind, size, count, monitored):
    case = kind, size, count, monitored
    if args.lazy_dispatch:
        return size == 256 if args.lazy_dispatch_retest else case not in LAZY_TAGLESS
    return not (args.completion_tagless_retest or case == TAGLESS_CASE
                or (args.dispatch_json and case in LARGE_TAGLESS_CASES)
                or (args.inline_push and case == PUSH_TAGLESS_CASE))


def check_completion(args, row):
    tagged = is_tagged(args, row['kind'], row['size'], row['n'], row['monitored'])
    monitored = row['monitored']
    retained = row['memory'][2][1]
    if args.lazy_dispatch:
        enabled = row['version'] in ('current', 'current-both')
        deferred = enabled and row['size'] >= 16384
        classes = [r'Illuminate\Queue\Events\JobQueueing', r'Illuminate\Queue\Events\JobQueued']
        if (row['lazy_events'] is not (row['version'] != 'v0.3.0') or row['lazy_dispatch'] is not enabled
                or [event[0] for event in row['warm_events']] != classes * 5
                or any(len(event) != 2 or event[1] is not deferred for event in row['warm_events'])):
            raise ValueError(f"Unexpected {row['version']} lazy dispatch events: {row['warm_events']}")
    if (row['tagged'] is not tagged or row['monitored_jobs'] != (row['n'] if monitored else 0)
            or ('bench:horizon:monitored_jobs' in retained) != monitored
            or ('bench:horizon:bench:catalog' in retained) != monitored):
        raise ValueError(f"Unexpected {row['version']} tags or monitored_jobs index")
    if args.metrics:
        n = row['n']
        inline = not args.dispatch_json and row['version'] in ('current', 'current-both')
        job = 'EncryptedBenchJob' if row['encrypted'] else 'CompressionBenchJob'
        keys = ('measured_jobs', 'measured_queues', 'queue:default', 'job:' + job)
        if (row['inline_metrics'] is not inline or row['queue_throughput'] != n or row['job_throughput'] != n
                or any('bench:horizon:' + key not in retained for key in keys)):
            raise ValueError(f"Unexpected {row['version']} Horizon metrics")
        # Draining one ordinary job uses poll, reserve history, ACK and completion.
        # Separate metrics add a fifth request. v0.3.0 also migrates separately
        # and runs a separate remember for monitored jobs. Its Predis uses EVAL.
        baseline = row['version'] == 'v0.3.0'
        count = (6 + int(monitored) if baseline else 4 if inline else 5) * n
        expected = (0, count) if baseline and row['transport'] == 'predis' else (count, 0)
        actual = row['drain_evalsha'], row['drain_eval']
        if actual != expected:
            raise ValueError(f"Unexpected {row['version']} (EVALSHA, EVAL) calls: {actual}, expected {expected}")
        if args.dispatch_json:
            # Check the observed request count as well as the setting, so a
            # fallback to separate queue and dashboard writes fails the run.
            combined = args.inline_push and row['version'] in ('current', 'current-both')
            if args.inline_push and row['inline_push'] is not combined:
                raise ValueError(f"Unexpected {row['version']} inline push setting")
            if args.inline_push:
                proofs = [{k for k in sample[1] if k.startswith('bench:horizon:idq:inline:')}
                          for sample in row['memory']]
                if (len(proofs[0]) != int(combined) or not proofs[0] == proofs[1] == proofs[2]
                        or any(not re.fullmatch(r'bench:horizon:idq:inline:[0-9a-f]{32}', k) for k in proofs[0])
                        or any(sample[1][k] <= 0 for sample in row['memory'] for k in proofs[0])
                        or set(row['memory'][0][1]) - proofs[0] != ({'bench:horizon:monitoring'} if monitored else set())):
                    raise ValueError(f"Unexpected {row['version']} inline push proof")
            count = n if combined else 2 * n
            expected = (0, count) if baseline and row['transport'] == 'predis' else (count, 0)
            actual = row['enqueue_evalsha'], row['enqueue_eval']
            if actual != expected:
                raise ValueError(f"Unexpected {row['version']} enqueue calls: {actual}, expected {expected}")


def run(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('REDIS_', 'BENCH_', 'ID_QUEUE_'))}
    env.update(REDIS_PORT='16386', BENCH_DISPOSABLE_REDIS_PORT='16386', BENCH_REDIS_ID=args.run_id, BENCH_TAGS='0')
    root = args.horizon.resolve()
    with TemporaryDirectory() as tmp, args.raw.open('x') as out:
        if args.notifications:
            trees = zip(tuple(args.sources)[:-1], (args.baseline, args.before_delivery, args.previous,
                                                   performance.HERE.parent), strict=True)
        elif args.metadata or args.dispatch_cost:
            trees = zip(tuple(args.sources)[:3], (args.baseline, args.previous, performance.HERE.parent), strict=True)
        else:
            trees = zip(args.sources, (args.baseline, args.previous, performance.HERE.parent), strict=True)
        copies = {v: prepare(src, Path(tmp) / v, v, args.sources) for v, src in trees}
        if args.notifications:
            copies['quiet'] = copies['default']
        elif args.metadata:
            copies['packed'] = copies['both'] = copies['compact']
        elif args.dispatch_cost:
            copies['previous-both'] = copies['previous']
            copies['current-both'] = copies['current']
        elif args.history:
            copies['trimmed'] = copies['default']
        elif not args.delivery:
            copies['sparse'] = copies['dense']
        for client, kind, size, count, encrypted, repeat, version, monitored in plan(args):
            script, digest = copies[version]
            env.update(REDIS_CLIENT=client, BENCH_ENCRYPTED=str(int(encrypted)),
                       BENCH_SPARSE=str(int(version == 'sparse')), BENCH_TRIM=str(int(version == 'trimmed')),
                       BENCH_TAGS=str(int(monitored)), BENCH_QUIET=str(int(version == 'quiet')))
            if args.completion:
                env['BENCH_JOB_TAGGED'] = str(int(is_tagged(args, kind, size, count, monitored)))
            if args.metrics:
                env['BENCH_INLINE'] = str(int(not args.dispatch_json and version in ('current', 'current-both')))
            if args.inline_push:
                env['BENCH_INLINE_PUSH'] = str(int(version in ('current', 'current-both')))
            if args.lazy_dispatch:
                env['BENCH_LAZY_EVENTS'] = str(int(version != 'v0.3.0'))
                env['BENCH_LAZY_DISPATCH'] = str(int(version in ('current', 'current-both')))
            if args.metadata or args.dispatch_cost:
                both = version in ('both', 'previous-both', 'current-both')
                env.update(BENCH_COMPACT=str(int(both or version == 'compact')),
                           BENCH_PACKED=str(int(both or version == 'packed')))
            cmd = ['php', '-d', 'memory_limit=512M', '-d', 'opcache.enable_cli=0',
                   '-d', f'auto_prepend_file={root}/vendor/autoload.php', script, root,
                   '16386', 'zstd', kind, str(size), str(count), str(repeat)]
            result = subprocess.run(cmd, env=env, text=True, capture_output=True)
            if result.returncode:
                raise RuntimeError(result.stdout + result.stderr)
            try:
                row = json.loads(result.stdout)
            except json.JSONDecodeError as error:
                raise RuntimeError(f'{version} {client} {size} repeat {repeat}: {result.stdout[:1200]}') from error
            row.update(version=version, source_sha256=digest,
                       memory=[json.loads(line) for line in result.stderr.splitlines()])
            if args.metadata or args.dispatch_cost:
                check_frames(row, args.dispatch_cost, args.attributes)
            if args.completion:
                check_completion(args, row)
            print(json.dumps(row, separators=(',', ':')), file=out, flush=True)
            print(client, kind, size, count, encrypted, repeat, version, flush=True)


def compare_history(medians, args):
    """Give each measured case equal weight, independent of batch size."""
    columns = ('jobs_s', 'php_us', 'redis_us', 'php_extra_B', 'resp_B', 'queued_B', 'retained_B', 'record_B')
    if args.dispatch_cost:
        columns += ('enqueue_php_us', 'enqueue_s', 'enqueue_extra_B')
    print('Reference target cases faster', *columns)
    comparisons = [('v0.3.0', 'delivery'), ('1be184a', 'delivery')] if args.delivery else [
        ('v0.3.0', 'trimmed'), ('9d94d09', 'trimmed'), ('default', 'trimmed'), ('9d94d09', 'default')]
    if args.notifications:
        comparisons = [(ref, target) for ref in ('v0.3.0', '1be184a', '372a675')
                       for target in ('default', 'quiet')] + [('default', 'quiet')]
    elif args.metadata:
        comparisons = [(ref, target) for ref in ('v0.3.0', 'ef62427') for target in ('compact', 'both')]
        comparisons += [('packed', 'both'), ('compact', 'both')]
    elif args.dispatch_cost:
        comparisons = [('v0.3.0', 'current'), ('v0.3.0', 'current-both'), ('previous', 'current'),
                       ('previous-both', 'current-both'), ('current', 'current-both')]
    for reference, target in comparisons:
        changes = defaultdict(list)
        for key, metrics in medians.items():
            if key[-1] != target:
                continue
            baseline = medians[(*key[:-1], reference)]
            for column in columns:
                changes[column].append(100 * (metrics[column] / baseline[column] - 1))
        print(reference, target, len(changes['jobs_s']), sum(v > 0 for v in changes['jobs_s']),
              *(f'{median(changes[k]):+.2f}%' for k in columns))


def summarize(args):
    groups = defaultdict(list)
    fields = ('transport', 'kind', 'size', 'n', 'encrypted', 'repeat', 'version', 'monitored')
    with args.raw.open() as source:
        for case, row in zip(plan(args), map(json.loads, source), strict=True):
            n, version = row['n'], row['version']
            before, queued, retained = row['memory']
            attempts = queued[1].get(KEY + ':attempts', 0)
            expected = args.sources[{'sparse': 'dense', 'trimmed': 'default'}.get(version, version)]
            monitored = row['monitored']
            if (tuple(row[k] for k in fields) != case or row['codec'] != 'zstd'
                    or row['source_sha256'] != expected
                    or row['compressed'] != (0 if row['size'] == 256 else n)
                    or [before[0], queued[0], retained[0]] != ['before', 'queued', 'retained']
                    or bool(before[2]) != (monitored or (args.inline_push and row['inline_push']))
                    or (attempts == 0) != (version == 'sparse')
                    or KEY + ':bodies' not in queued[1] or any(k.startswith(KEY) for k in retained[1])
                    or any('record' not in p[1] or sum(p[1].values()) != p[2] for p in (queued, retained))):
                raise ValueError(f'Unexpected sample {case}')
            metrics = performance.measure(row)
            data = {k: metrics[k] for k in ('jobs_s', 'php_us', 'redis_us', 'php_extra_B', 'resp_B', 'full_cpu_us')}
            if args.sources is not SOURCES:
                data.update(monitored=int(monitored), record_B=retained[1]['record']/n)
            if args.notifications:
                tokens = queued[1].get(KEY + ':notify', 0)
                if (tokens == 0) != (version == 'quiet'):
                    raise ValueError('Unexpected notification list')
                data.update(notify_B=tokens/n)
            if args.metadata or args.dispatch_cost:
                check_frames(row, args.dispatch_cost, args.attributes)
                data.update(frame_B=row['frame_bytes']/n)
            if args.dispatch_cost:
                enqueue = row['enqueue']
                data.update(enqueue_php_us=enqueue['php_cpu_us']/n, enqueue_s=metrics['enqueue_s'],
                            enqueue_extra_B=enqueue['php_extra_bytes'], enqueue_peak_B=enqueue['php_peak_bytes'])
            if args.completion:
                check_completion(args, row)
                drain = row['drain']
                data.update(tagged=int(row['tagged']), monitored_jobs=row['monitored_jobs'],
                            drain_s=metrics['drain_s'], drain_php_us=drain['php_cpu_us']/n,
                            drain_redis_us=drain['redis']['cpu_us']/n, drain_operations=drain['redis']['commands']/n)
            if args.metrics:
                data.update(inline_metrics=int(row['inline_metrics']), queue_throughput=row['queue_throughput'],
                            job_throughput=row['job_throughput'], drain_evalsha=row['drain_evalsha']/n,
                            drain_eval=row['drain_eval']/n)
            if args.dispatch_json:
                data.update(enqueue_evalsha=row['enqueue_evalsha']/n, enqueue_eval=row['enqueue_eval']/n,
                            enqueue_redis_us=enqueue['redis']['cpu_us']/n)
            if args.lazy_dispatch:
                data.update(lazy_events=int(row['lazy_events']), lazy_dispatch=int(row['lazy_dispatch']),
                            deferred_events=sum(event[1] for event in row['warm_events']))
            if args.inline_push:
                data.update(inline_push=int(row['inline_push']),
                            proof_B=sum(v for k, v in before[1].items() if k.startswith('bench:horizon:idq:inline:'))
                            if row['inline_push'] else 0)
            if args.delivery or args.notifications or args.metadata or args.dispatch_cost:
                data.update({k: metrics[k] for k in ('enqueue_B', 'drain_B', 'read_B', 'read_php_us', 'read_extra_B')})
            data.update(queued_B=queued[2]/n, attempts_B=attempts/n, retained_B=retained[2]/n,
                        queue_only_B=sum(v for k, v in queued[1].items() if k.startswith(KEY))/n,
                        operations=sum(row[p]['redis']['commands'] for p in ('enqueue', 'drain'))/n)
            groups[(*case[:5], version)].append(data)
    medians = {}
    with args.csv.open('x') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow([*fields[:5], 'version', *data])
        for key, samples in groups.items():
            if len(samples) != (6 if args.delivery else 5 if args.notifications or args.metadata or args.dispatch_cost else 4):
                raise ValueError('Unexpected number of samples for case')
            medians[key] = {k: round(median(s[k] for s in samples), 4) for k in data}
            writer.writerow([*key, *medians[key].values()])
    print(sum(k[3] * len(g) for k, g in groups.items()), 'verified jobs')
    if args.sources is not SOURCES:
        compare_history(medians, args)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--before-delivery', type=Path)
    parser.add_argument('--run-id', help='Run ID from the private socket of your disposable instance')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--history', action='store_true', help='Measure raw Horizon timestamps against 9d94d09')
    mode.add_argument('--tag-retest', action='store_true', help='Repeat monitored cases with three times as many jobs')
    mode.add_argument('--delivery', action='store_true', help='Measure default settings against 1be184a in all six orders')
    mode.add_argument('--notifications', action='store_true', help='Compare nonblocking and default workers')
    mode.add_argument('--metadata', action='store_true', help='Compare compact metadata with and without encrypted packing')
    mode.add_argument('--dispatch-cost', action='store_true', help='Compare dispatch and IQ4 costs with v0.3.0 and 16a2eb3')
    mode.add_argument('--dispatch-retest', action='store_true', help='Repeat the monitored dispatch cases with larger batches')
    mode.add_argument('--attributes', action='store_true', help='Compare attributed jobs with v0.3.0 and 89174d1')
    mode.add_argument('--attribute-retest', action='store_true', help='Repeat the encrypted 4 KiB Predis case in larger batches')
    mode.add_argument('--completion', action='store_true', help='Compare Horizon tag handling with v0.3.0 and c7cb000')
    mode.add_argument('--completion-retest', action='store_true', help='Repeat the tagged unmonitored encrypted Predis case')
    mode.add_argument('--completion-tagless-retest', action='store_true', help='Repeat the encrypted Predis case without job tags')
    mode.add_argument('--metrics', action='store_true', help='Compare inline metrics with v0.3.0 and a6a2c0f')
    mode.add_argument('--metrics-retest', action='store_true', help='Repeat inline metrics on tagless encrypted Predis jobs')
    mode.add_argument('--metrics-tagged-retest', action='store_true', help='Repeat inline metrics on tagged encrypted Predis jobs')
    mode.add_argument('--metrics-small-retest', action='store_true', help='Repeat the tagged encrypted 256 B Predis case')
    mode.add_argument('--dispatch-json', action='store_true', help='Compare dispatch encoding with v0.3.0 and d1b16b9')
    mode.add_argument('--inline-push', action='store_true', help='Compare combined enqueue with v0.3.0 and 4eb23af')
    mode.add_argument('--lazy-dispatch', action='store_true', help='Compare deferred Laravel events with v0.3.0 and 70f8323')
    mode.add_argument('--lazy-dispatch-retest', action='store_true', help='Repeat tagless and small-job outliers in larger batches')
    args = parser.parse_args()
    if args.lazy_dispatch_retest:
        args.lazy_dispatch = True
    if args.inline_push or args.lazy_dispatch:
        args.dispatch_json = True
    if args.dispatch_json:
        args.metrics = True
    if args.metrics_retest or args.metrics_tagged_retest or args.metrics_small_retest:
        args.metrics = args.completion_retest = True
        args.completion_tagless_retest = args.metrics_retest
    if args.metrics:
        args.completion = True
    if args.completion_tagless_retest:
        args.completion_retest = True
    if args.completion_retest:
        args.completion = True
    if args.attribute_retest or args.completion:
        args.attributes = True
    if args.dispatch_retest or args.attributes:
        args.dispatch_cost = True
    if args.dispatch_retest:
        HISTORY_CASES = [('catalog', 4096, 375, True)]
    if args.tag_retest:
        args.history = True
        HISTORY_CASES = [('catalog', 4096, 375, True)]
    args.sources = (LAZY_DISPATCH if args.lazy_dispatch else INLINE_PUSH if args.inline_push
                    else DISPATCH_JSON if args.dispatch_json else METRICS if args.metrics
                    else COMPLETION if args.completion else ATTRIBUTES if args.attributes
                    else DISPATCH if args.dispatch_cost
                    else METADATA if args.metadata else NOTIFICATIONS if args.notifications else DELIVERY if args.delivery
                    else HISTORY if args.history else SOURCES)
    if args.horizon:
        if args.notifications and not args.before_delivery:
            parser.error('Provide 1be184a with --before-delivery')
        if not all((args.baseline, args.previous, args.run_id)):
            parser.error('Provide both source trees and the disposable run ID')
        run(args)
    summarize(args)
