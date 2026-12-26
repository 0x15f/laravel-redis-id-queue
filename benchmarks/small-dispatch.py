#!/usr/bin/env python3
"""Measure scalar payload reuse across small jobs and larger controls."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
fixture = import_module('delayed-push')
SOURCES = {
    'v0.3.0': fixture.SOURCES['v0.3.0'],
    'previous': import_module('lazy-migrations').SOURCES['candidate'],  # 2640032
    'candidate': 'cccab0c002ecc27a8adc619ea8d2c1caa26272b4b7387541a59a4642282065b8',
}
CASES = [
    (False, 'tagless', 'catalog', 256),
    (False, 'unmonitored', 'catalog', 256),
    (False, 'monitored', 'catalog', 256),
    (True, 'tagless', 'catalog', 256),
    (False, 'tagless', 'catalog', 4096),
    (False, 'unmonitored', 'mixed', 65536),
]


def plan():
    for i in range(6):
        for client in ('phpredis', 'predis'):
            for case in CASES:
                if i >= 3 and case[-1] != 256:
                    continue
                for encrypted in (False, True):
                    for offset in ((0, 1, 2) if i < 3 else (0, 2, 1)):
                        yield (client, *case, encrypted), i + 1, tuple(SOURCES)[(i + offset) % 3]


def prepare(source, target, version):
    return fixture.prepare(source, target, version, fingerprints=SOURCES)


def validate(row, expected):
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True)


read_metrics = fixture.read_metrics


if __name__ == '__main__':
    fixture.main(sys.modules[__name__])
