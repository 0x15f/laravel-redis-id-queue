#!/usr/bin/env python3
"""Repeat the mixed 64 KiB empty-set controls in all six orders. Live runs clear disposable Redis."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
push = import_module('push-membership')
SOURCES = push.SOURCES
prepare = push.prepare
validate = push.validate
read_metrics = push.read_metrics


def plan():
    for i in range(6):
        for client in ('phpredis', 'predis'):
            for encrypted in (False, True):
                for offset in ((0, 1, 2) if i < 3 else (0, 2, 1)):
                    case = (client, False, 'unmonitored', 'mixed', 65536, encrypted)
                    yield case, i + 1, tuple(SOURCES)[(i + offset) % 3]


if __name__ == '__main__':
    push.fixture.main(sys.modules[__name__])
