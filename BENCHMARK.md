# Horizon bandwidth and performance

**The 90% bandwidth target was met for the synthetic catalog workload at 16 KiB and above.** At 64 KiB with no monitored tags, Redis traffic fell from 540,552 to 35,438 bytes per job. That includes enqueue, worker processing, dashboard storage and one full dashboard read. With one monitored tag per job the reduction was 94.2%. Mixed and opaque inputs stayed below the target.

**Cross-zone estimate.** If half of 10 TB matches this 64 KiB untagged workload and the rest is unaffected, the estimate is 4.67 TB saved. If all bytes match, it is 9.34 TB. Those examples require both directions and phases to cross zones in the observed proportions. Apply ratios to bytes by direction, phase and workload. Redis protocol counters exclude replication, TLS, network headers and unrelated data. The experiment ran on loopback with synthetic data. No production traffic was sampled.

Open results/explore.html offline to change dashboard read frequency, matching traffic share and volume. Its figures use the main three-run matrix. The longer confirmation runs below use five repetitions.

## 64 KiB catalog confirmation

Every setting ran five batches of 240 jobs per tag mode. Values are medians. Jobs/s divides completed jobs by sequential enqueue and worker drain time. CPU and incremental PHP heap below cover those two phases. Redis queued memory is the total increase after enqueue. Retained memory is the increase after drain, including indexes, metrics and client buffers. Both are per job.

### No monitored tags

| Variant | KiB/job with read | Saved | Jobs/s (range) | PHP CPU µs/job | Redis CPU µs/job | PHP extra KiB/batch | Queued KiB/job | Retained KiB/job |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Stock Horizon | 527.9 | 0.0% | 389 (373–418) | 1629 | 986 | 474.3 | 161.0 | 80.8 |
| Previous driver | 244.1 | 53.8% | 539 (482–586) | 1560 | 361 | 486.2 | 89.1 | 80.8 |
| Binary, no codec | 261.8 | 50.4% | 654 (602–783) | 927 | 621 | 386.7 | 161.9 | 80.4 |
| Binary, Zstd 3 | 34.6 | 93.4% | 841 (763–1116) | 911 | 250 | 384.5 | 17.4 | 8.9 |
| Binary, LZ4 | 59.3 | 88.8% | 998 (736–1115) | 754 | 264 | 400.5 | 33.0 | 16.7 |

| Variant | Enqueue KiB | Drain KiB | Read KiB | To Redis KiB | From Redis KiB | Read PHP µs | CPU incl. read µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Stock Horizon | 150.1 | 302.8 | 75.0 | 303.9 | 224.0 | 143 | 2785 |
| Previous driver | 83.5 | 85.6 | 75.0 | 161.3 | 82.8 | 142 | 2035 |
| Binary, no codec | 130.1 | 66.5 | 65.2 | 132.0 | 129.7 | 229 | 1872 |
| Binary, Zstd 3 | 16.5 | 9.7 | 8.4 | 18.5 | 16.2 | 243 | 1505 |
| Binary, LZ4 | 28.8 | 15.9 | 14.6 | 30.8 | 28.5 | 226 | 1230 |

### One monitored tag per job

| Variant | KiB/job with read | Saved | Jobs/s (range) | PHP CPU µs/job | Redis CPU µs/job | PHP extra KiB/batch | Queued KiB/job | Retained KiB/job |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Stock Horizon | 603.2 | 0.0% | 320 (306–398) | 1906 | 1193 | 474.6 | 160.7 | 80.9 |
| Previous driver | 319.5 | 47.0% | 452 (402–626) | 1763 | 467 | 486.5 | 89.3 | 80.8 |
| Binary, no codec | 262.4 | 56.5% | 621 (578–700) | 977 | 663 | 386.7 | 162.0 | 80.7 |
| Binary, Zstd 3 | 35.2 | 94.2% | 803 (495–985) | 969 | 300 | 384.5 | 17.8 | 9.1 |
| Binary, LZ4 | 60.0 | 90.1% | 783 (694–923) | 912 | 355 | 400.5 | 32.9 | 16.7 |

| Variant | Enqueue KiB | Drain KiB | Read KiB | To Redis KiB | From Redis KiB | Read PHP µs | CPU incl. read µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Stock Horizon | 150.3 | 377.9 | 75.0 | 379.1 | 224.1 | 187 | 3387 |
| Previous driver | 83.7 | 160.8 | 75.0 | 236.6 | 82.9 | 155 | 2417 |
| Binary, no codec | 130.3 | 66.9 | 65.2 | 132.6 | 129.8 | 232 | 1909 |
| Binary, Zstd 3 | 16.7 | 10.1 | 8.4 | 19.0 | 16.2 | 244 | 1497 |
| Binary, LZ4 | 29.1 | 16.3 | 14.6 | 31.4 | 28.6 | 219 | 1526 |

The second table gives per-job measurements. The first three columns and the next two split the same bytes by phase and by direction. Do not sum both sets. Medians were calculated independently.

**Trade-offs.** For the untagged confirmation, Zstd reduced queue-phase PHP CPU 44.1%, Redis CPU 74.6%, queue-phase incremental PHP peak 18.9% and retained Redis memory 88.9%. Dashboard reads still return expanded JSON. PHP read CPU rose from 143 to 243 µs per job. Total measured PHP plus Redis CPU including the read fell 46.0%. LZ4 delivered the highest median throughput in that run and saved 88.8% of traffic. Throughput on the shared Boat host varied, so use a canary before setting worker counts.

## Bandwidth reduction across the matrix

All figures include one completed-job read. Each percentage compares with uncompressed stock Horizon at the same size and tag setting. The previous driver used Zstd level 3 on the queue and kept stock JSON dashboard storage. The current uncompressed option includes the new data structures, dashboard representation, script caching and metrics changes.

### Catalog without monitored tags

| Field | Previous driver | Binary, no codec | Zstd 3 | LZ4 |
|---|---:|---:|---:|---:|
| 256 B | 24.2% | 44.1% | 44.1% | 44.1% |
| 1 KiB | 37.2% | 46.3% | 66.7% | 61.1% |
| 4 KiB | 46.4% | 48.8% | 81.4% | 76.6% |
| 16 KiB | 51.8% | 50.0% | 90.2% | 85.4% |
| 64 KiB | 53.7% | 50.4% | 93.4% | 88.8% |
| 256 KiB | 54.3% | 50.5% | 94.4% | 89.6% |
| 1 MiB | 54.4% | 50.6% | 94.6% | 89.8% |

### Catalog with a monitored tag

| Field | Previous driver | Binary, no codec | Zstd 3 | LZ4 |
|---|---:|---:|---:|---:|
| 4 KiB | 40.8% | 53.7% | 82.5% | 78.2% |
| 64 KiB | 47.0% | 56.5% | 94.2% | 90.1% |
| 1 MiB | 47.6% | 56.7% | 95.2% | 91.1% |

### Mixed without monitored tags

| Field | Previous driver | Binary, no codec | Zstd 3 | LZ4 |
|---|---:|---:|---:|---:|
| 256 B | 23.9% | 43.6% | 43.6% | 43.6% |
| 1 KiB | 32.8% | 44.9% | 58.2% | 51.9% |
| 4 KiB | 39.0% | 46.3% | 66.8% | 59.4% |
| 16 KiB | 42.9% | 47.0% | 72.4% | 64.2% |
| 64 KiB | 44.3% | 47.3% | 74.6% | 65.7% |
| 256 KiB | 44.8% | 47.3% | 75.3% | 66.2% |
| 1 MiB | 44.9% | 47.4% | 75.5% | 66.3% |

### Opaque without monitored tags

| Field | Previous driver | Binary, no codec | Zstd 3 | LZ4 |
|---|---:|---:|---:|---:|
| 256 B | 23.6% | 43.0% | 43.0% | 43.0% |
| 1 KiB | 31.1% | 43.2% | 54.9% | 47.7% |
| 4 KiB | 33.7% | 43.5% | 56.3% | 43.5% |
| 16 KiB | 35.2% | 43.7% | 57.2% | 43.7% |
| 64 KiB | 35.8% | 43.7% | 57.5% | 43.7% |
| 256 KiB | 36.0% | 43.7% | 57.7% | 43.7% |
| 1 MiB | 36.0% | 43.7% | 57.8% | 43.7% |

## Method and limits

- 360 matrix batches with 30,090 jobs plus 50 longer confirmation batches with 12,000 jobs. Fresh PHP processes, prebuilt data, five warmups, a separate replay for compression checks, dedicated Redis, and rotated order. The 1 KiB encoding threshold and 5% minimum saving were enabled. The input size is the length of one string field.
- Synthetic catalog fields contain varied product rows. Mixed fields interleave 128-byte catalog and pseudorandom Base64 segments. Opaque fields are pseudorandom Base64. These retain some compressibility and do not represent encrypted jobs. Encrypted object commands bypass compression. For 256-byte jobs the queued Redis memory increase can exceed stock. Small records also have proportionally larger metadata overhead.
- Laravel's worker handled every job through Testbench with Horizon listeners active. The handler checked order and field hashes. The dashboard phase fetched every completed job once through the repository in pages of 25, parsed the JSON and verified the original serialized command. Browser HTTP responses, supervisor polling, concurrent saturation and business logic were outside the benchmark.
- Redis INFO counters were corrected for meter traffic. PHP CPU is user plus system from getrusage. Redis CPU includes sampling and background work. PHP extra uses the larger phase peak over its own starting heap and excludes memory outside Zend. Redis memory deltas use used_memory. Raw peak_bytes is the lifetime high-water mark of the server. See TESTING.md for versions and reproduction.
- The CSV files include enqueue, drain, dashboard, both traffic directions, PHP heap, CPU, rates and ranges. The raw JSONL files contain all original batch counters. Positive change_pct means an increase relative to stock, so traffic savings appear as negative changes in CSV.
