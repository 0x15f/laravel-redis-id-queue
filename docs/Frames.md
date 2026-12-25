# Queue and Horizon with packing off

Across 16 cases with no monitored tags, the candidate processed **22.9% more jobs per second** than v0.3.0 at the median. Median PHP CPU fell 19.5%, Redis CPU fell 13.7%, combined CPU including a dashboard read fell 16.0%, incremental peak PHP allocation fell 19.0% and Redis protocol traffic fell 5.1%. Each case has equal weight. Traffic savings ranged from 0.17% to 55.41%. Redis CPU rose 1.9% on plain 64 KiB catalog jobs with PhpRedis.

These changes include the [previous optimizations](Dispatch.md). Compared with `f5ed756` alone, traffic and peak allocation were essentially unchanged. Throughput improved in 10 cases and fell in six, ranging from −15.6% to +17.5% with a median of +1.6%. Combined CPU fell 0.7% at the median and rose 9.5% for plain 64 KiB catalog jobs with PhpRedis. Shared-host timings varied. There is no clear general speedup over the previous build with packing disabled.

For [encrypted packing](PackedBenchmarks.md) and [compression disabled on the baseline](PackOnly.md), see the separate tests. A 99.99% reduction would leave one byte in every 10,000. Even the ciphertext alone can exceed that budget for high-entropy data. These runs did not achieve a 99.99% improvement across workloads.

## Measurements

Numbers in parentheses compare candidate and v0.3.0 medians. Jobs/s and CPU cover enqueue and processing. Traffic includes one full dashboard read per job. Peak is incremental PHP heap allocation for the batch. The [PhpRedis](../results/frames-phpredis.csv) and [Predis](../results/frames-predis.csv) tables include the intermediate build and Redis memory.

| Client | Field | Job | Jobs/s | PHP µs/job | Redis µs/job | Traffic B/job | Peak KiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| PhpRedis | 256 B catalog | Plain | 1,058 (+28.0%) | 574 (-21.9%) | 373 (-11.9%) | 6,831 (-5.5%) | 32.8 (-1.2%) |
| PhpRedis | 256 B catalog | Encrypted | 1,088 (+35.7%) | 576 (-25.1%) | 347 (-16.6%) | 8,595 (-4.4%) | 34.4 (-1.1%) |
| PhpRedis | 4 KiB catalog | Plain | 952 (+17.7%) | 657 (-19.2%) | 367 (-14.0%) | 7,985 (-4.7%) | 56.4 (-10.3%) |
| PhpRedis | 4 KiB catalog | Encrypted | 755 (+11.5%) | 906 (-12.0%) | 419 (-5.0%) | 13,214 (-2.9%) | 65.3 (-22.1%) |
| PhpRedis | 64 KiB catalog | Plain | 553 (+3.2%) | 1,202 (-13.5%) | 480 (+1.9%) | 35,371 (-1.1%) | 304.4 (-19.7%) |
| PhpRedis | 64 KiB catalog | Encrypted | 307 (+22.7%) | 2,646 (-18.1%) | 614 (-13.5%) | 61,363 (-0.6%) | 501.3 (-31.5%) |
| PhpRedis | 64 KiB mixed | Plain | 519 (+32.6%) | 1,363 (-27.7%) | 571 (-15.5%) | 129,091 (-0.3%) | 302.7 (-18.4%) |
| PhpRedis | 64 KiB mixed | Encrypted | 244 (+30.3%) | 3,172 (-24.6%) | 919 (-15.5%) | 227,778 (-0.2%) | 501.3 (-33.7%) |
| Predis | 256 B catalog | Plain | 1,021 (+11.2%) | 620 (-10.0%) | 365 (-8.6%) | 6,831 (-55.4%) | 33.6 (-2.3%) |
| Predis | 256 B catalog | Encrypted | 966 (+13.9%) | 662 (-12.6%) | 370 (-11.9%) | 8,595 (-49.7%) | 35.7 (-2.8%) |
| Predis | 4 KiB catalog | Plain | 845 (+18.5%) | 771 (-16.2%) | 421 (-12.7%) | 7,985 (-51.5%) | 57.5 (-8.5%) |
| Predis | 4 KiB catalog | Encrypted | 760 (+23.0%) | 905 (-19.8%) | 412 (-18.2%) | 13,214 (-39.1%) | 65.3 (-22.1%) |
| Predis | 64 KiB catalog | Plain | 598 (+25.6%) | 1,192 (-22.8%) | 467 (-14.7%) | 35,371 (-19.4%) | 304.4 (-19.7%) |
| Predis | 64 KiB catalog | Encrypted | 322 (+22.0%) | 2,496 (-19.3%) | 587 (-14.4%) | 61,363 (-12.2%) | 501.3 (-31.5%) |
| Predis | 64 KiB mixed | Plain | 488 (+23.4%) | 1,437 (-21.9%) | 609 (-11.7%) | 129,090 (-6.2%) | 336.8 (-9.2%) |
| Predis | 64 KiB mixed | Encrypted | 258 (+23.7%) | 3,019 (-19.9%) | 867 (-16.0%) | 227,777 (-3.6%) | 544.8 (-28.0%) |

## Reproduce

Use the [earlier test setup](Dispatch.md#reproduce) and set `stock` to the absolute path of the locked test app. The runs used PHP 8.4.29, Laravel 13.48, Horizon 5.52, Zstd level 3, encrypted compression on, compact history, packing off and pending payload reuse off. Each client and input ran 150 jobs per version in all six version orders, totaling 43,200 verified jobs. The [PhpRedis](../results/frames-phpredis.jsonl) and [Predis](../results/frames-predis.jsonl) raw samples record source hashes. The candidate fingerprint was `b683d3a7424f4129251b16ecb4c8ad6dee9581a929002b26952bdb6096f95385`. Measurements on loopback exclude TLS, TCP headers and replication. Cross-zone bills depend on deployment topology and job mix.

Choose an available CPU. For a two-version comparison omit the `f5ed756` archive and `--previous` argument.

```sh
set -eu
work=$(mktemp -d)
mkdir "$work/base" "$work/previous"
git archive v0.3.0 src config VERSION | tar -x -C "$work/base"
git archive f5ed756 src config | tar -x -C "$work/previous"
for client in phpredis predis; do
    stem="$work/frames-$client"
    python3 benchmarks/performance.py run "$stock" "$work/base" "$stem.jsonl" \
        --cpu 3 --client "$client" --previous "$work/previous" --reps 6
    python3 benchmarks/performance.py summarize "$stem.jsonl" "$stem.csv"
done
```
