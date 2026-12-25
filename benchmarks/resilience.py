#!/usr/bin/env python3
"""Exercise the Horizon harness with optional Redis recovery safeguards."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

root, results = sys.argv[1:]
here = Path(__file__).resolve().parent
port = os.environ["BENCH_DISPOSABLE_REDIS_PORT"]
if port != "16381" or os.environ["REDIS_PORT"] != port:
    sys.exit("Set REDIS_PORT and BENCH_DISPOSABLE_REDIS_PORT to disposable Redis port 16381.")
variants = [
    ("stock", "stock", False, False),
    ("zstd", "zstd", False, False),
    ("zstd-mirror", "zstd", True, False),
    ("zstd-mirror-receipts", "zstd", True, True),
]
with TemporaryDirectory() as scratch, open(results, "x") as output:
    bench = Path(scratch) / "benchmarks"
    bench.mkdir()
    for name in ["horizon.php", "RedisMeter.php", "Fixtures.php"]:
        shutil.copy(here / name, bench)
    (bench.parent / "src").symlink_to(here.parent / "src", target_is_directory=True)
    subprocess.run(["patch", "--batch", "-p0", "-i", here / "resilience.patch"], cwd=bench, check=True)

    for repeat in range(1, 6):
        offset = (repeat - 1) % len(variants)
        for label, codec, mirror, receipts in variants[offset:] + variants[:offset]:
            env = dict(os.environ, BENCH_TAGS="0", BENCH_MIRROR=str(int(mirror)),
                       BENCH_RECEIPTS=str(int(receipts)))
            cmd = ["php", "-d", "memory_limit=512M", bench / "horizon.php", root,
                   port, codec, "catalog", "65536", "240", str(repeat)]
            row = json.loads(subprocess.check_output(cmd, env=env, text=True))
            assert (row["codec"], row["mirror"], row["receipts"]) == (codec, mirror, receipts)
            assert row["n"] == 240 and not row["monitored"]
            assert row["compressed"] == (0 if codec == "stock" else 240)
            row["codec"] = label  # Group each configuration separately in summary.py.
            print(json.dumps(row, separators=(",", ":")), file=output, flush=True)
            print(repeat, label, flush=True)
