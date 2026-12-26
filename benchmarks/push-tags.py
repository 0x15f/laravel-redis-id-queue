#!/usr/bin/env python3
"""Count tag lookups inside and outside the inline push script. Live tests clear disposable Redis."""
import sys
from importlib import import_module

sys.dont_write_bytecode = True
encoding = import_module('command-encoding')
fixture = encoding.fixture
SOURCES = {
    'v0.3.0': encoding.SOURCES['v0.3.0'],
    'previous': encoding.SOURCES['candidate'],  # fca09af
    'candidate': '832b7749dd5650474bfc25ec12884f9f860b7b3b34fc63301c80007988b93f01',
}
CASES = [
    (False, 'unmonitored', 'catalog', 256),
    (False, 'unmonitored', 'catalog', 4096),
    (False, 'unmonitored', 'mixed', 65536),
    (True, 'unmonitored', 'catalog', 4096),
    (False, 'tagless', 'catalog', 256),
    (False, 'tagless', 'catalog', 4096),
    (False, 'monitored', 'catalog', 256),
    (False, 'monitored', 'catalog', 4096),
]


def plan(cases=CASES):
    for i in range(6):
        for client in ('phpredis', 'predis'):
            for case in cases:
                if i >= 3 and case[3] == 65536:
                    continue
                for encrypted in (False, True):
                    for offset in ((0, 1, 2) if i < 3 else (0, 2, 1)):
                        yield (client, *case, encrypted), i + 1, tuple(SOURCES)[(i + offset) % 3]


def prepare(source, target, version, *, fingerprints=SOURCES):
    script = encoding.prepare(source, target, version, fingerprints=fingerprints)
    text = script.read_text()
    edits = {
        '$enqueue = measure': r"""$tagCalls = static function () use ($client): array {
    preg_match_all('/^cmdstat_(smembers|scard|sismember):calls=(\d+),/m', $client->rawCommand('INFO', 'commandstats'), $matches);
    $counts = array_combine($matches[1], $matches[2]);

    return [(int) ($counts['smembers'] ?? 0), (int) ($counts['scard'] ?? 0), (int) ($counts['sismember'] ?? 0)];
};
[$membersBefore, $cardBefore, $hitsBefore] = $tagCalls();
$enqueue = measure""",
        '$enqueue_evalsha =': """[$membersAfter, $cardAfter, $hitsAfter] = $tagCalls();
$smembers = $membersAfter - $membersBefore;
$scard = $cardAfter - $cardBefore;
$sismember = $hitsAfter - $hitsBefore;
$enqueue_evalsha =""",
        "'inline_push', 'enqueue'": "'inline_push', 'smembers', 'scard', 'sismember', 'enqueue'",
    }
    for marker, replacement in edits.items():
        if text.count(marker) != 1:
            raise ValueError('Unexpected benchmark hook ' + marker)
        text = text.replace(marker, replacement)
    script.write_text(text)
    return script


def validate(row, expected):
    case, _, version = expected
    fixture.validate(row, expected, fingerprints=SOURCES, previous_delayed=True,
                     packed_metadata=version != 'v0.3.0')
    tags = case[2]
    inline = version == 'candidate'
    members = 0 if tags == 'tagless' or (inline and tags == 'unmonitored') else fixture.N
    # A populated set probes at pushes 69, 86, 103 and 120, after 65 warm-up pushes.
    cards = {'tagless': 0, 'unmonitored': fixture.N, 'monitored': 4}[tags] if inline else 0
    if (row['smembers'], row['scard']) != (members, cards):
        raise ValueError(f"Unexpected tag calls {expected}: {row['smembers']}, {row['scard']}")


def read_metrics(row):
    return dict(encoding.read_metrics(row), smembers=row['smembers']/fixture.N, scard=row['scard']/fixture.N)


if __name__ == '__main__':
    fixture.main(sys.modules[__name__])
