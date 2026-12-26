#!/usr/bin/env python3
"""Reproduce migration and reservation costs using the delayed-job harness."""
import argparse
import sys
from pathlib import Path

sys.dont_write_bytecode = True
import due


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', type=Path)
    parser.add_argument('csv', type=Path)
    parser.add_argument('--horizon', type=Path)
    parser.add_argument('--baseline', type=Path)
    parser.add_argument('--previous', type=Path, help='Source tree for the selected reference')
    parser.add_argument('--reference', choices=('1cdf5da', '497c9e1'), default='1cdf5da')
    parser.add_argument('--candidate', type=Path, default=due.bench.HERE.parent)
    parser.add_argument('--cpu', type=int, default=1)
    parser.add_argument('--jobs', type=int, default=60)
    parser.add_argument('--small', action='store_true', help='Retest 256-byte plain jobs in isolation')
    parser.add_argument('--rotation', action='store_true', help='Use three cyclic orders instead of six permutations')
    args = parser.parse_args()
    due.REFERENCES['previous'] = {
        '1cdf5da': '6b809399f71b1bbe880c24d6fff99e5b30327eef2aa110e806883ac79f739045',
        '497c9e1': '18e8096c5640910d2694d0a9abd9f2ac04cf0cc6e3cd8a6ac451693ba64a0b21',
    }[args.reference]
    due.CASES = [
        ('horizon-id', False, 1, encrypted, kind, size)
        for kind, size in due.bench.CASES for encrypted in (False, True)
    ] + [
        ('horizon-id', True, 1, True, 'catalog', 4096),
        ('horizon-id', True, 1, True, 'mixed', 65536),
        ('horizon-id', False, 100, False, 'catalog', 256),
        ('horizon-id', False, 100, True, 'mixed', 65536),
        ('redis-id', False, 1, False, 'catalog', 256),
        ('redis-id', False, 1, True, 'mixed', 65536),
    ]
    if args.small:
        due.CASES = [case for case in due.CASES if not case[3] and case[5] == 256]
    if args.horizon:
        if args.baseline is None or args.previous is None:
            parser.error('New measurements require --baseline and --previous')
        due.run(args)
    due.summarize(args, include_worker=True)


if __name__ == '__main__':
    main()
