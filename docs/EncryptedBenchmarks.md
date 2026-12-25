# Encrypted jobs with Horizon

With a 64 KiB synthetic catalog field and no monitored tags, enabling the ID driver with encrypted-command compression reduced Redis traffic from **827,658 to 61,777 bytes per job** compared with stock Horizon. That’s **92.5% less traffic** including one dashboard read. Compared with the same ID driver without encrypted-command compression, Zstd saved another 411,520 bytes per job.

The savings depend on the input. At 4 KiB the reduction against stock was 78.3%. The 256-byte jobs stayed below the compression threshold. Moving IDs and using compact dashboard storage still cut traffic by 40.6%, though queued Redis memory increased from 3.3 to 4.1 KiB per job.

Budget additional CPU for encrypted dashboard reads. At 64 KiB, PHP spent 873 µs per read with Zstd, compared with 425 µs on stock Horizon. For queue processing alone, adding Zstd to the ID driver increased median PHP CPU from 3,706 to 4,303 µs per job. Both ID variants used less PHP CPU than stock for that size.

Throughput varied substantially on this shared host. A three-run pilot showed a slowdown at 4 KiB. In the six-run comparison below, both stock and Zstd reached 516 jobs/s at the median. Their ranges overlap. Use the byte counts for traffic planning and rerun with representative data and infrastructure before sizing workers. Keep secrets and attacker-controlled input out of the same compression context.

## What ran

Each job implements Laravel’s `ShouldBeEncrypted` and `ShouldQueue` contracts. No job code compresses fields. The ID driver uses compact Horizon storage for both variants. Only the Zstd variant enables `compress_encrypted`. The threshold is 1,024 bytes and the compression level is 3. Mirrors, receipts and monitored tags are off.

The benchmark runs 180 jobs per batch, six batches per size and driver, for 9,720 measured jobs. Each ordering of the three variants runs once. A separate replay verifies the frame version, codec, queue and dashboard copies and the original serialized command. A worker checks the order and content of every delivered job. After the timed read, an extra untimed read decrypts every returned command and verifies its contents.

The input size is the length of the synthetic catalog field before encryption. Traffic counts Redis protocol bytes in both directions for enqueue, drain and one full dashboard read per job in pages of 25. It excludes replication, persistence, TCP and TLS. Compression can increase CPU time because the driver opens the encrypted command, compresses it and seals it again. The worker and dashboard restore Laravel’s expected encrypted format.

## Queue throughput and memory

Values are medians, with the full throughput range in parentheses. Jobs/s divides completed jobs by sequential enqueue and worker drain time. PHP CPU and Redis CPU in this table cover enqueue and drain. PHP extra memory is the higher incremental peak of those two phases per batch. Queued and retained memory are changes in Redis memory per job, after enqueue and after drain. Both include Horizon storage.

| Input | Driver | Traffic B/job | Saved | Jobs/s (range) | PHP CPU µs/job | Redis CPU µs/job | PHP extra KiB/batch | Queued KiB/job | Retained KiB/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 B | Stock Horizon | 15,180 | — | 908 (367–1329) | 763 | 488 | 43.2 | 3.3 | 2.1 |
| 256 B | ID, compression off | 9,013 | 40.6% | 652 (531–1683) | 1,075 | 825 | 36.7 | 4.1 | 2.2 |
| 256 B | ID, Zstd 3 | 9,013 | 40.6% | 1050 (750–1583) | 640 | 414 | 36.7 | 4.1 | 2.3 |
| 4 KiB | Stock Horizon | 62,949 | — | 516 (212–781) | 1,556 | 1,133 | 86.6 | 16.7 | 8.7 |
| 4 KiB | ID, compression off | 36,312 | 42.3% | 673 (272–1498) | 1,079 | 747 | 75.5 | 21.1 | 10.7 |
| 4 KiB | ID, Zstd 3 | 13,644 | 78.3% | 516 (279–1111) | 1,394 | 879 | 85.7 | 7.0 | 3.7 |
| 64 KiB | Stock Horizon | 827,658 | — | 80 (69–135) | 8,945 | 5,987 | 726.6 | 258.4 | 128.8 |
| 64 KiB | ID, compression off | 473,297 | 42.8% | 183 (111–391) | 3,706 | 2,559 | 607.5 | 256.9 | 128.3 |
| 64 KiB | ID, Zstd 3 | 61,777 | 92.5% | 181 (138–238) | 4,303 | 1,728 | 733.7 | 33.2 | 17.1 |

## Dashboard reads

The read phase includes fetching completed records and checking JSON, status, order and presence of ciphertext. Full jobs/s includes that read. Queue traffic below includes Horizon writes.

| Input | Driver | Queue B/job | Read B/job | Read PHP CPU µs/job | Read Redis CPU µs/job | Read PHP extra KiB/batch | Full jobs/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 B | Stock Horizon | 13,430 | 1,751 | 7 | 6 | 93 | 896 |
| 256 B | ID, compression off | 7,100 | 1,913 | 15 | 9 | 94 | 641 |
| 256 B | ID, Zstd 3 | 7,100 | 1,913 | 13 | 7 | 94 | 1016 |
| 4 KiB | Stock Horizon | 54,374 | 8,575 | 45 | 28 | 258 | 497 |
| 4 KiB | ID, compression off | 27,575 | 8,738 | 41 | 13 | 371 | 639 |
| 4 KiB | ID, Zstd 3 | 10,574 | 3,071 | 79 | 15 | 272 | 492 |
| 64 KiB | Stock Horizon | 709,839 | 117,819 | 425 | 123 | 3,174 | 77 |
| 64 KiB | ID, compression off | 355,314 | 117,984 | 550 | 118 | 3,183 | 165 |
| 64 KiB | ID, Zstd 3 | 46,674 | 15,104 | 873 | 52 | 3,239 | 155 |

## Reproduce

Use the [test environment](../TESTING.md) with Laravel 13.48.0, Horizon 5.52.0, PHP 8.4.29, PhpRedis 6.3.0 and Linux Docker. Start in the package root. Set `stock` to the absolute Horizon checkout path and leave loopback port 16386 free. The [runner](../benchmarks/encrypted.py) applies an [encrypted job patch](../benchmarks/encrypted.patch) to a temporary copy of the existing Horizon benchmark. It launches Redis 8.12.2 in a disposable container, verifies its run ID against the container-local Unix socket, uses `FLUSHDB` between trials and removes the container on exit.

```sh
out=$(mktemp -d)
python3 benchmarks/encrypted.py "$stock" "$out/encrypted.jsonl"
python3 benchmarks/summary.py "$out/encrypted.jsonl" "$out/encrypted.csv"
```

[Raw batches](../results/encrypted.jsonl) · [Summary CSV](../results/encrypted.csv)
