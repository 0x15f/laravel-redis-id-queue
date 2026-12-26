#!/usr/bin/env python3
"""Benchmark complete Horizon pages, including the large-page fallback."""
import shutil
import subprocess
import sys
from importlib import import_module
from pathlib import Path

sys.dont_write_bytecode = True
fixture = import_module('delayed-push')
SOURCES = {
    'v0.3.0': fixture.SOURCES['v0.3.0'],
    'previous': import_module('lazy-migrations').SOURCES['candidate'],  # 2640032
    'candidate': 'f7bd79b78ed06d70eb71fc94f3a9cff292c8b850bf72f5f40d0f1ee24aed3a7d',
}
CASES = [
    (False, 'unmonitored', 'catalog', 256),
    (False, 'tagless', 'catalog', 4096),
    (False, 'monitored', 'catalog', 4096),
    (False, 'tagless', 'catalog', 65536),
    (False, 'unmonitored', 'mixed', 65536),
    (True, 'tagless', 'catalog', 4096),
]


def plan():
    for i in range(3):
        for client in ('phpredis', 'predis'):
            for case in CASES:
                for encrypted in (False, True):
                    for offset in range(3):
                        yield (client, *case, encrypted), i + 1, tuple(SOURCES)[(i + offset) % 3]


def prepare(source, target, version):
    # Apply the rejected experiment only to a temporary copy of 2640032.
    if version == 'candidate':
        source = target.parent / 'prototype'
        for folder in ('src', 'config'):
            shutil.copytree(target.parent / 'previous' / folder, source / folder)
        patch = Path(__file__).resolve().with_suffix('.patch')
        subprocess.run(['patch', '--batch', '-p1', '-i', patch], cwd=source, check=True)
    script = fixture.prepare(source, target, version, fingerprints=SOURCES)
    text = script.read_text()
    edits = {
        '$readDashboard = function': "$pages = " + ('true' if version == 'candidate' else 'false') + """;
config(['id-queue.dashboard_pages' => $pages]);
$readDashboard = function""",
        '$dashboard = measure($meter, $readDashboard);': """[$sha, $eval] = $scriptCounts();
$dashboard = measure($meter, $readDashboard);
[$reads, $cold] = $scriptCounts();
$reads -= $sha;
$cold -= $eval;""",
        "echo json_encode(compact('delayed',": "echo json_encode(compact('pages', 'reads', 'cold', 'delayed',",
    }
    for marker, replacement in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Missing or ambiguous dashboard hook: ' + marker)
        text = text.replace(marker, replacement)
    script.write_text(text)
    return script


def validate(row, expected):
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True)
    pages = row['version'] == 'candidate'
    # Three warmed pages of 25, 25 and 10 records. Every row needs one
    # HMGET. A large page can also read the first rows before falling back.
    commands = row['dashboard']['redis']['commands']
    if (row['pages'] != pages or row['reads'] != (3 if pages else 0) or row['cold'] != 0
            or commands < fixture.N + row['reads']
            or (commands != fixture.N + row['reads'] and not (pages and row['kind'] == 'mixed'))):
        raise ValueError(f"Unexpected dashboard calls: {commands}, {row['reads']}, {row['cold']}")


def read_metrics(row):
    phase = row['dashboard']['redis']
    return dict(read_in_B=phase['in_bytes']/fixture.N, read_out_B=phase['out_bytes']/fixture.N,
                page_scripts=row['reads'], extra_hmget=phase['commands']-fixture.N-row['reads'])


if __name__ == '__main__':
    fixture.main(sys.modules[__name__])
