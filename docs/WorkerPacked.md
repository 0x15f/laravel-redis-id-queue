# Packed jobs with deferred Horizon event JSON

For encrypted jobs with a 64 KiB field, the candidate used **18.2% less incremental peak worker heap** at the median than `7ac7e03`. All 36 matched batches at this size used less memory during processing. Throughput rose 4.3% at the median. Dispatch still set the higher peak, so the overall queue peak barely changed.

Across all sizes, throughput rose 2.9% at the median and fell in 26 of 60 comparisons. Individual changes ranged from −31.6% to +40.0%. The two smaller inputs still used eager encoding and saw lower throughput in aggregate. The results give stronger evidence for reduced worker heap on large commands than for a general speedup.

Relative to **v0.3.0**, the packed candidate transferred 43.7% fewer Redis protocol bytes, used 27.7% less incremental queue heap and processed 20.6% more jobs per second at the median. These gains include earlier driver and IQ3 changes. Dashboard PHP CPU rose 3.1% at the median, and four of 60 batches had lower throughput than v0.3.0.

## What changed

All three builds ran unmodified Laravel `ShouldBeEncrypted` jobs through `horizon-id` with compact Horizon history, encrypted compression, Zstd level 3 and a 1,024-byte compression threshold. The released v0.3.0 build wrote IQ1 or IQ2. Both `7ac7e03` and the candidate used `pack_encrypted=true` and wrote IQ3. [Upgrade all readers](Encryption.md#deploy-readers-first) before enabling IQ3 writes.

Only the candidate enabled `lazy_events`. On PHP 8.4, it can wait to encode large command strings until a listener requests raw event JSON. The candidate also changed how it checks the expanded size of a packed command. This experiment measures the two changes together. A listener that always reads raw event JSON can erase the savings. No custom listener did that here. The threshold is 16 KiB of encrypted command text. The 256-byte and 4 KiB fields stayed on the eager path. The 64 KiB fields exceeded the threshold. None of these inputs reached the separate optimization for rebuilding 1–4 MiB ciphertexts.

## Median changes in 60 matched batches

Percentages pair each candidate batch with the same input, client and repetition. Each pair carries equal weight. Higher throughput is better. Lower CPU, memory and traffic are better. Counts compare unrounded numbers.

| Metric | vs v0.3.0 | vs 7ac7e03 | Lower / tied / higher vs 7ac7e03 |
| --- | ---: | ---: | ---: |
| Queue throughput | +20.6% | +2.9% | 26 / 0 / 34 |
| Queue PHP CPU | -17.3% | -3.8% | 35 / 0 / 25 |
| Queue Redis CPU | -16.9% | +1.1% | 28 / 0 / 32 |
| Combined CPU with dashboard | -14.7% | -2.0% | 33 / 0 / 27 |
| Dispatch PHP CPU | -23.7% | -5.1% | 38 / 0 / 22 |
| Worker PHP CPU | -8.6% | -0.5% | 31 / 0 / 29 |
| Dashboard PHP CPU | +3.1% | +0.4% | 28 / 0 / 32 |
| Peak additional PHP heap | -27.7% | 0.0% | 6 / 54 / 0 |
| Dispatch heap | -27.7% | 0.0% | 6 / 54 / 0 |
| Worker heap | -18.2% | -5.8% | 36 / 24 / 0 |
| Dashboard heap | -1.7% | 0.0% | 0 / 60 / 0 |
| Protocol bytes | -43.7% | <0.1% change | 36 / 0 / 24 |
| Queued Redis memory | -36.4% | <0.1% change | 27 / 0 / 33 |
| Retained Redis memory | -35.3% | <0.1% change | 29 / 0 / 31 |

## Effect by input size

Matched changes relative to `7ac7e03`. Each 64 KiB row in the detailed results below contributes six pairs. The two smaller sizes only include the catalog fixture.

| Input field | Pairs | Jobs/s | PHP CPU | Redis CPU | Full CPU | Peak queue heap | Peak worker heap |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 B | 12 | -6.2% | +6.3% | +7.1% | +5.5% | 0.0% | 0.0% |
| 4 KiB | 12 | -1.8% | +2.3% | -0.2% | +1.8% | 0.0% | 0.0% |
| 64 KiB | 36 | +4.3% | -4.4% | +1.2% | -3.2% | 0.0% | -18.2% |

## Queue processing

Arrows show absolute medians for **7ac7e03 → candidate**. Changes use medians of paired percentages, which may differ from ratios of medians. Throughput divides 150 jobs by total dispatch and worker time. PHP and Redis CPU cover those two phases. Full CPU adds the dashboard phase.

| Client and input | Jobs/s | Jobs/s Δ | PHP µs/job | Redis µs/job | Worker PHP Δ | Full CPU Δ |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PhpRedis · 256 B catalog | 1,736.3 → 1,760.1 | -12.2% | 380.1 → 374.2 | 198.2 → 195.0 | +13.5% | +14.5% |
| PhpRedis · 4 KiB catalog | 1,086.6 → 1,156.5 | +2.1% | 650.7 → 614.1 | 269.8 → 250.0 | -7.2% | -1.7% |
| PhpRedis · 64 KiB catalog | 492.4 → 502.2 | +5.2% | 1,730.6 → 1,675.3 | 301.4 → 318.0 | +0.6% | -1.9% |
| PhpRedis · 64 KiB mixed | 353.3 → 379.3 | +6.6% | 2,341.5 → 2,174.0 | 469.4 → 463.8 | -3.2% | -5.3% |
| PhpRedis · 64 KiB binary | 508.0 → 507.6 | +1.4% | 1,437.3 → 1,413.2 | 528.0 → 558.5 | -1.3% | -1.3% |
| Predis · 256 B catalog | 1,551.6 → 1,575.7 | +3.4% | 423.9 → 433.9 | 208.0 → 207.6 | +2.2% | -3.2% |
| Predis · 4 KiB catalog | 1,012.5 → 977.7 | -3.8% | 711.0 → 733.8 | 276.0 → 290.5 | +4.3% | +3.2% |
| Predis · 64 KiB catalog | 443.6 → 450.6 | +1.7% | 1,890.6 → 1,845.0 | 324.1 → 352.4 | +0.3% | -0.8% |
| Predis · 64 KiB mixed | 353.8 → 374.6 | +4.2% | 2,345.9 → 2,236.0 | 461.2 → 439.9 | -4.9% | -3.2% |
| Predis · 64 KiB binary | 456.8 → 491.3 | +6.5% | 1,607.9 → 1,479.2 | 582.7 → 557.0 | +1.5% | -4.4% |

## Memory and bandwidth

PHP heap figures are the incremental peak for each phase of a batch, measured separately from each phase’s starting allocation. The queue peak uses the larger of dispatch and worker peaks. It excludes the dashboard read. Retained memory measures the server-wide Redis increase after drain, including history. Traffic includes the two queue phases and a read of every Horizon record in pages of 25. TCP, TLS, replication and persistence are excluded.

| Client and input | Dispatch KiB | Worker KiB | Read KiB | Traffic KiB/job | Retained KiB/job |
| --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis · 256 B catalog | 34.1 → 34.1 | 21.3 → 21.3 | 88.0 → 88.0 | 7.3 → 7.3 | 2.1 → 2.0 |
| PhpRedis · 4 KiB catalog | 65.3 → 65.3 | 57.7 → 57.7 | 265.1 → 265.1 | 9.9 → 9.9 | 2.8 → 2.8 |
| PhpRedis · 64 KiB catalog | 501.3 → 501.3 | 481.7 → 393.9 | 3,209.1 → 3,209.1 | 36.3 → 36.3 | 10.9 → 10.9 |
| PhpRedis · 64 KiB mixed | 501.3 → 501.3 | 481.7 → 453.9 | 3,269.1 → 3,269.1 | 127.7 → 127.7 | 32.5 → 32.6 |
| PhpRedis · 64 KiB binary | 548.8 → 548.8 | 481.7 → 366.5 | 3,172.9 → 3,172.9 | 262.3 → 262.3 | 80.8 → 80.6 |
| Predis · 256 B catalog | 35.0 → 35.0 | 21.3 → 21.3 | 88.0 → 88.0 | 7.3 → 7.3 | 2.2 → 2.1 |
| Predis · 4 KiB catalog | 65.3 → 65.3 | 57.7 → 57.7 | 265.1 → 265.1 | 9.9 → 9.9 | 2.8 → 2.8 |
| Predis · 64 KiB catalog | 501.3 → 501.3 | 481.7 → 393.9 | 3,209.1 → 3,209.1 | 36.3 → 36.3 | 10.9 → 10.9 |
| Predis · 64 KiB mixed | 501.3 → 501.3 | 481.7 → 453.9 | 3,269.1 → 3,269.1 | 127.7 → 127.7 | 32.6 → 32.5 |
| Predis · 64 KiB binary | 580.8 → 548.8 | 481.7 → 366.5 | 3,172.9 → 3,172.9 | 262.3 → 262.3 | 80.1 → 80.8 |

## Method and data

Six permutations of three builds, two Redis clients and five inputs produced 180 fresh PHP processes with 150 timed jobs each. This totals 27,000 measured jobs. No tags were monitored. The benchmark used no mirrors, completion receipts or pending-frame reuse. Each untimed check validated frame versions, compression decisions, matching queue and dashboard bodies, decrypted contents, queue cleanup and worker timers. Job handlers checked order and content. The [fixtures](../benchmarks/Fixtures.php) use synthetic product data. The binary case uses deterministic pseudorandom bytes. Both the binary case and the smallest catalog case skipped compression.

Tests ran on Boat with PHP 8.4.29, Laravel 13.48.0, Horizon 5.52.0, PhpRedis 6.3.0, Predis 3.8.2 and standalone Redis 8.12.2. Both Redis and PHP ran on logical CPU 2 over loopback. Shared host activity and application listeners can affect timings. The [raw results](../results/packed-versions.jsonl) include per-phase counters. The [summary](../results/packed-versions.csv) includes all three builds and per-case comparisons.

Source fingerprints cover PHP files in `src` and `config`.

- v0.3.0 — `97da9f202e16618da8cf101011f922ff0f3d60575b575ddc1b137882e542f989`
- 7ac7e03 — `b683d3a7424f4129251b16ecb4c8ad6dee9581a929002b26952bdb6096f95385`
- Candidate — `565279d09457649024e385e6c466db27f8c90702328ed98816f429c6c5657d36`

## Reproduce

Prepare the [pinned Horizon checkout](../TESTING.md#prepare-the-test-app) on PHP 8.4 or newer. Set `stock` to its absolute path and reserve loopback port 16430. The benchmark expects Linux, Docker, Git, Python 3.10+, taskset and GNU patch. Run these commands from the package root. The patch changes only temporary copies of the [earlier encrypted benchmark](PackedBenchmarks.md).

```sh
set -eu
work=$(mktemp -d)
cp benchmarks/packed.py benchmarks/packed.patch "$work/"
patch --batch -p0 -d "$work" < benchmarks/packed-versions.patch
export PYTHONPATH="$PWD/benchmarks"

# Rebuild and check the supplied CSV offline.
python3 "$work/packed.py" results/packed-versions.jsonl "$work/replay.csv"
cmp "$work/replay.csv" results/packed-versions.csv

# Run a fresh comparison. Choose an available CPU.
mkdir "$work/base" "$work/previous"
git archive v0.3.0 src config VERSION | tar -x -C "$work/base"
git archive 7ac7e03 src config | tar -x -C "$work/previous"
python3 "$work/packed.py" "$work/new.jsonl" "$work/new.csv" \
    --horizon "$stock" --baseline "$work/base" --previous "$work/previous" --cpu 2
```
