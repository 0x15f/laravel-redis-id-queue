"""Repeat the smallest PhpRedis workload with the original paired harness."""
from argparse import Namespace
from pathlib import Path
import sys

sys.dont_write_bytecode = True
import performance


def repeat(horizon, baseline, output):
    performance.CASES = (('catalog', 256),)
    args = Namespace(horizon=horizon, baseline=baseline, output=output,
                     client='phpredis', jobs=150, reps=16, cpu=2, reuse_pending=False, lazy_events=False)
    performance.run(args)
    performance.summarize(Namespace(input=output, output=output.with_suffix('.csv')))


if __name__ == '__main__':
    repeat(*(Path(arg).resolve() for arg in sys.argv[1:]))
