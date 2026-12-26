# Lowering the compression threshold for small jobs

For plain jobs with a field of 0, 64 or 256 bytes, setting `threshold` to 512 instead of 1,024 reduced median Redis traffic by **21.6%**. The median server memory increase per job fell 25.9% at enqueue and 20.2% after processing. Even the empty field traveled inside a serialized envelope of roughly 740 bytes.

That saving has a cost. With the lower threshold, median PHP CPU per job changed by +12.6%, dashboard PHP CPU by +29.3% and throughput by -9.0% in these 36 matched pairs. 23 pairs had lower throughput. Prefer 512 on connections dominated by small, unencrypted jobs when network or Redis memory matters more than CPU. Start with 1,024 for mixed workloads. Check with representative payloads and dashboard usage before changing a production connection.

## What the threshold controls

Set `'threshold' => 512` on the individual queue connection or use `ID_QUEUE_THRESHOLD=512` with the global configuration. Refresh cached configuration and restart long-running workers and producers. Existing jobs and retained history are unchanged. Roll back by restoring the previous value and refreshing those processes again. Retain all required decoders.

- Plain jobs apply the threshold to the full serialized envelope. The 512-byte field already compressed with the existing threshold. Setting the threshold to zero gave no additional savings for these plain jobs.
- With [encrypted compression](Encryption.md) enabled, the driver checks both the encrypted command and the inner serialized representation. A smaller threshold can trigger extra decryption work even if the driver keeps the original command. A 512-byte threshold saved traffic only on the largest encrypted input here. Zero also saved some traffic with a 256-byte encrypted field, at a higher cost per read.
- This experiment kept [pending frame reuse](../OPERATIONS.md#reuse-a-pending-horizon-payload) disabled. Frames smaller than 512 bytes are ineligible for reuse. Systems with it enabled can see different savings.

## Changes relative to a 1,024-byte threshold

Each row combines both clients and the six version orders. The compression column shows the percentage of jobs that used Zstd with the selected threshold. The remaining columns show medians of paired percentage changes.

| Job | Field | Threshold | Zstd | Traffic | Jobs/s | PHP CPU | Redis CPU | Peak PHP | Queued Redis | Retained Redis |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Plain | 0 B | 512 | 100% | -21.5% | -19.9% | +27.1% | +20.4% | -3.2% | -25.9% | -19.2% |
| Plain | 0 B | 0 | 100% | -21.5% | -10.8% | +15.8% | +5.7% | -3.2% | -25.4% | -19.1% |
| Plain | 64 B | 512 | 100% | -21.6% | +2.1% | +0.2% | -5.7% | -3.1% | -28.4% | -22.3% |
| Plain | 64 B | 0 | 100% | -21.6% | -4.3% | +7.9% | -1.7% | -3.1% | -28.1% | -20.7% |
| Plain | 256 B | 512 | 100% | -24.3% | -9.4% | +12.7% | +6.5% | -4.8% | -25.2% | -19.9% |
| Plain | 256 B | 0 | 100% | -24.3% | -9.4% | +11.1% | +8.0% | -4.8% | -25.6% | -19.8% |
| Plain | 512 B | 512 | 100% | 0.0% | -0.2% | +0.3% | +2.0% | 0.0% | -0.3% | -0.2% |
| Plain | 512 B | 0 | 100% | 0.0% | +3.1% | -2.7% | -3.5% | 0.0% | -0.2% | 0.0% |
| Encrypted | 0 B | 512 | 0% | 0.0% | -7.5% | +7.9% | +7.2% | 0.0% | 0.0% | -0.1% |
| Encrypted | 0 B | 0 | 0% | 0.0% | -1.8% | +4.0% | -1.7% | 0.0% | +0.1% | -0.1% |
| Encrypted | 64 B | 512 | 0% | 0.0% | -7.9% | +8.1% | +9.5% | 0.0% | 0.0% | -0.6% |
| Encrypted | 64 B | 0 | 0% | 0.0% | -10.0% | +12.4% | +9.1% | 0.0% | -0.1% | -0.2% |
| Encrypted | 256 B | 512 | 0% | 0.0% | +6.1% | -3.4% | -8.0% | 0.0% | +0.1% | 0.0% |
| Encrypted | 256 B | 0 | 100% | -4.1% | -11.7% | +18.8% | +3.5% | 0.0% | -0.1% | -7.7% |
| Encrypted | 512 B | 512 | 100% | -12.0% | -4.8% | +11.1% | -5.9% | -2.1% | -9.2% | -8.6% |
| Encrypted | 512 B | 0 | 100% | -12.0% | -7.4% | +13.0% | -1.1% | -2.1% | -9.9% | -8.8% |

## Reproduce

All 28,800 jobs ran on `7f55613` with compact Horizon storage, no tags, encrypted compression enabled, IQ3 packing off, eager events and Zstd level 3. The [raw batches](../results/thresholds.jsonl) and [per-client summary](../results/thresholds.csv) include 100 jobs per batch under each threshold on both PhpRedis and Predis. Each run used all six orders of 1,024, 512 and zero. The harness verifies queue bodies, dashboard records and delivered job contents. The same build and setup ran with only the threshold changed.

Traffic includes one full dashboard read per job. Jobs/s and CPU cover dispatch and processing. Peak PHP measures incremental heap across queue phases. Redis memory includes changes to server buffers and allocator state. Comparable cases with identical compression decisions can still vary in runtime and memory on the shared host. These figures exclude TLS, replication and network headers.

Use the [locked Horizon test app](../TESTING.md#prepare-the-test-app), PHP 8.4.29, Python 3.10+, Linux, Docker, taskset and GNU patch. Set `stock` to the absolute path of that checkout. Reserve port 16433 on loopback and choose an available CPU.

```bash
set -eu
work=$(mktemp -d)
git archive 7f55613 src config | tar -x -C "$work"
python3 benchmarks/thresholds.py results/thresholds.jsonl "$work/replay.csv"
cmp results/thresholds.csv "$work/replay.csv"
python3 benchmarks/thresholds.py "$work/test.jsonl" "$work/test.csv" \
    --source "$work" --horizon "$stock" --cpu 1
```
