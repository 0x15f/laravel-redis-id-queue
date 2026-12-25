# Packing encrypted jobs without compression

Packing preserved the original Laravel ciphertext and reduced traffic even when Zstd could not shrink the job. For a 64 KiB pseudorandom field, Redis traffic fell from 473–481 KB to 269 KB per job. Enabling Zstd on the packed jobs used more PHP CPU and saved no additional traffic on those fields. For 64 KiB catalog fields, Zstd cut traffic further to 37 KB per job, about 92% below v0.3.0 with encrypted compression disabled. For the comparison with Zstd enabled throughout, see [packed encrypted jobs](PackedBenchmarks.md).

Packing alone delivered the highest median throughput in all six comparisons. On the 64 KiB binary workload, PhpRedis processed 424 jobs/s with packing alone and 362 with Zstd enabled. Predis processed 405 and 341 jobs/s respectively. For 64 KiB catalog jobs, enabling Zstd reduced the Redis memory retained after processing from about 80 to 11 KiB/job on both clients.

We compared three settings with `ShouldBeEncrypted` jobs, Horizon dashboard storage and no monitored tags.

- **v0.3.0** used the released driver with encrypted compression off. It wrote IQ1.
- **Pack** enabled `pack_encrypted` and left `compress_encrypted` off. It wrote IQ3.
- **Pack + Zstd** enabled both settings with Zstd level 3 and a 1,024-byte threshold. Every catalog job used compression. Every binary job fell back to packing alone.

The last two settings used the same code. Differences from v0.3.0 include other driver improvements. Before enabling IQ3, [deploy compatible readers everywhere](Encryption.md#deploy-readers-first). Packing alone avoids compressing plaintext. It still exposes ciphertext length.

## Measurements

### PhpRedis

| Field | Setting | Traffic B/job | Jobs/s | PHP µs/job | Redis µs/job | PHP peak KiB | Retained KiB/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB catalog | v0.3.0 | 36,291 | 779 | 827 | 450 | 65.0 | 10.7 |
| 4 KiB catalog | Pack | 22,871 | 969 | 665 | 368 | 57.7 | 5.7 |
| 4 KiB catalog | Pack + Zstd | 10,102 | 767 | 903 | 404 | 57.7 | 2.6 |
| 64 KiB catalog | v0.3.0 | 473,219 | 325 | 2,025 | 1,055 | 597.0 | 128.7 |
| 64 KiB catalog | Pack | 268,638 | 430 | 1,574 | 756 | 539.4 | 79.7 |
| 64 KiB catalog | Pack + Zstd | 37,201 | 338 | 2,455 | 509 | 491.9 | 10.8 |
| 64 KiB binary | v0.3.0 | 473,219 | 314 | 2,089 | 1,068 | 597.0 | 127.0 |
| 64 KiB binary | Pack | 268,638 | 424 | 1,578 | 777 | 539.4 | 79.6 |
| 64 KiB binary | Pack + Zstd | 268,639 | 362 | 1,978 | 784 | 539.4 | 80.7 |

### Predis

| Field | Setting | Traffic B/job | Jobs/s | PHP µs/job | Redis µs/job | PHP peak KiB | Retained KiB/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB catalog | v0.3.0 | 44,383 | 768 | 852 | 452 | 79.0 | 10.7 |
| 4 KiB catalog | Pack | 22,871 | 868 | 758 | 389 | 67.4 | 5.6 |
| 4 KiB catalog | Pack + Zstd | 10,103 | 757 | 938 | 384 | 57.7 | 2.6 |
| 64 KiB catalog | v0.3.0 | 481,311 | 316 | 2,070 | 1,066 | 715.0 | 126.0 |
| 64 KiB catalog | Pack | 268,639 | 413 | 1,672 | 754 | 571.4 | 80.7 |
| 64 KiB catalog | Pack + Zstd | 37,201 | 330 | 2,531 | 497 | 491.9 | 10.8 |
| 64 KiB binary | v0.3.0 | 481,311 | 311 | 2,135 | 1,076 | 715.0 | 127.0 |
| 64 KiB binary | Pack | 268,639 | 405 | 1,691 | 776 | 571.4 | 79.9 |
| 64 KiB binary | Pack + Zstd | 268,639 | 341 | 2,126 | 806 | 571.4 | 79.9 |

Values are medians of six batches of 100 jobs per configuration. Each of the six possible run orders appeared once per client and workload. Traffic covers Redis requests and responses for enqueue, processing and one dashboard read per job in pages of 25. Jobs/s, PHP CPU and Redis CPU cover enqueue and processing only. PHP peak is the larger incremental allocation across those two phases per batch. Retained memory is the Redis memory change after the queue drained, divided by job count. These measurements come from a single Linux host with PHP and an isolated Redis container sharing CPU 1. They exclude TLS, replication and cross-zone latency.

The runner checked 10,800 measured jobs. An untimed replay verified the frame version, codec, identical queue and dashboard bodies and byte-for-byte equality of each decrypted serialized command. The [raw samples](../results/pack-only.jsonl) include source fingerprints. The [CSV](../results/pack-only.csv) includes throughput ranges, dashboard reads and paired percentage changes.

## Reproduce

Prepare the [locked Horizon test app](../TESTING.md#prepare-the-test-app), set `stock` to its absolute path and reserve port 16432. Run from the package root with GNU patch, Docker, taskset and Python 3.10+. The patch modifies a temporary copy of the [encrypted benchmark](PackedBenchmarks.md).

```sh
set -eu
work=$(mktemp -d)
cp benchmarks/packed.py benchmarks/packed.patch "$work/"
patch --batch -d "$work" -p0 < benchmarks/pack-only.patch
export PYTHONPATH="$PWD/benchmarks"
python3 "$work/packed.py" results/pack-only.jsonl "$work/rebuilt.csv"
git clone --depth 1 --branch v0.3.0 https://github.com/0x15f/laravel-redis-id-queue.git "$work/baseline"
python3 "$work/packed.py" "$work/test.jsonl" "$work/test.csv" \
  --horizon "$stock" --baseline "$work/baseline" --cpu 1
```
