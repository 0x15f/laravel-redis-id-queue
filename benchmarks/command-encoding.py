#!/usr/bin/env python3
"""Compare event encoding and encrypted packing on matched queue and dashboard workloads."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
fixture = import_module('delayed-push')
SOURCES = {
    'v0.3.0': fixture.SOURCES['v0.3.0'],
    'previous': 'bf04c9b34a65bd2a36b1814c89f3a3b3a619b0c7ce02190992c4574b21f608c3',
    'candidate': '5a84f7d6ef764d48e090d8b64f8a2fc1163034ad72b3106fb7c682c34f65a5c9',
}
CASES = [
    (False, 'tagless', 'catalog', 256),
    (False, 'unmonitored', 'catalog', 4096),
    (False, 'tagless', 'catalog', 65536),
    (False, 'unmonitored', 'mixed', 65536),
    (False, 'monitored', 'catalog', 65536),
    (True, 'unmonitored', 'mixed', 65536),
]


def plan():
    for i in range(3):
        for client in ('phpredis', 'predis'):
            for case in CASES:
                for encrypted in (True, False):
                    for offset in range(3):
                        yield (client, *case, encrypted), i + 1, tuple(SOURCES)[(i + offset) % 3]


def prepare(source, target, version, *, fingerprints=SOURCES):
    script = fixture.prepare(source, target, version, fingerprints=fingerprints)
    if version != 'v0.3.0':
        # Enable IQ4 and packing independently of lazy event options.
        text = script.read_text()
        for flag in ('BENCH_COMPACT', 'BENCH_PACKED'):
            marker = f"getenv('{flag}') === '1'"
            if text.count(marker) != 1:
                raise ValueError('Missing or ambiguous option ' + flag)
            text = text.replace(marker, 'true')
        script.write_text(text)
    return script


def validate(row, expected):
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True,
                     packed_metadata=expected[-1] != 'v0.3.0')


def read_metrics(row):
    return {'worker_php_us': row['drain']['php_cpu_us'] / fixture.N}


if __name__ == '__main__':
    fixture.main(sys.modules[__name__])
