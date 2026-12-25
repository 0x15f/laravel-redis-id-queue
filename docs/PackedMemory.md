# Large IQ3 command memory

The IQ3 reader avoids copying long ciphertext just to measure its serialized size. For ciphertext from 1 through 4 MiB it rebuilds the two Base64 layers in aligned pieces, reducing the intermediate buffers. This lowered peak PHP heap by 38.1% on both tested sizes. Above 4 MiB a single pass avoids repeated buffer growth. A pilot that chunked 12 MiB reads cost 34% more CPU. The final build kept the same peak as the previous implementation there. On large writes the driver verifies the two Base64 layers separately. The queue format is unchanged. Existing commands require no migration. [Boundary tests](../tests/packed.php) cover both encodings and the size limit.

The table compares the previous IQ3 implementation (`7ac7e03`) with this one. Each row shows the median of 28 batches per version, seven after one warm-up in each of four fresh PHP 8.4.29 processes on Boat CPU 1. Peak allocation is PHP heap above a starting point that already includes both inputs. The results exclude Laravel encryption, network and queue processing. Large string allocation timings depend on heap state. CPU includes one byte comparison per batch for successful calls. Timings under a few microseconds are noisy, especially when an invalid size is rejected immediately.

| Ciphertext | Operation | CPU µs/call | Peak KiB |
| ---: | --- | ---: | ---: |
| 4 KiB | read | 0.63 → 0.63 | 16.00 → 16.00 |
| 4 KiB | invalid | 0.62 → 0.63 | 8.06 → 8.06 |
| 4 KiB | write | 0.95 → 0.94 | 24.41 → 24.41 |
| 64 KiB | read | 3.52 → 2.88 | 204.00 → 204.00 |
| 64 KiB | invalid | 1.32 → 0.59 | 68.06 → 1.10 |
| 64 KiB | write | 9.87 → 9.77 | 292.41 → 292.41 |
| 512 KiB | read | 37.27 → 32.55 | 1,596.00 → 1,596.00 |
| 512 KiB | invalid | 7.66 → 0.62 | 516.06 → 1.10 |
| 512 KiB | write | 101.28 → 96.20 | 2,280.41 → 2,280.41 |
| 1,024 KiB | read | 593.16 → 89.88 | 3,192.00 → 1,976.00 |
| 1,024 KiB | invalid | 17.09 → 0.62 | 1,028.06 → 1.10 |
| 1,024 KiB | write | 1,199.16 → 833.56 | 4,560.41 → 4,560.41 |
| 4,096 KiB | read | 5,583.38 → 4,531.25 | 12,748.05 → 7,892.02 |
| 4,096 KiB | invalid | 768.88 → 0.75 | 4,100.09 → 1.10 |
| 4,096 KiB | write | 9,180.25 → 7,307.00 | 18,212.48 → 18,212.48 |
| 12,288 KiB | read | 20,319.50 → 16,901.00 | 38,236.05 → 38,236.05 |
| 12,288 KiB | invalid | 3,536.00 → 1.00 | 12,292.09 → 1.10 |
| 12,288 KiB | write | 32,090.50 → 28,025.50 | 54,624.48 → 54,624.48 |

Read reconstructs the exact command string. Write verifies that packing preserves all original bytes. Invalid passes an expanded length one byte below the true size. The [original](../results/packed-memory-previous.csv) and [current](../results/packed-memory-candidate.csv) measurements include batch sizes. Each PHP process uses independent random bytes.

```bash
set -eu
work=$(mktemp -d)
git archive 7ac7e03 src | tar -x -C "$work"
order=(previous candidate candidate previous candidate previous previous candidate)
for i in "${!order[@]}"; do
    variant=${order[i]}
    src=.
    if test "$variant" = previous; then src="$work"; fi
    taskset -c 1 php -d memory_limit=512M benchmarks/packed-memory.php "$src" > "$work/trial.csv"
    out="$work/packed-memory-$variant.csv"
    if ! test -f "$out"; then echo "run,$(head -1 "$work/trial.csv")" > "$out"; fi
    tail -n +2 "$work/trial.csv" | sed "s/^/$i,/" >> "$out"
done
```
