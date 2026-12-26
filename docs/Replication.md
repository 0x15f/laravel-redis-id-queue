# How much traffic does a delayed Horizon job generate?

The [migration benchmark](MigrationCosts.md) isolated a sorted set operation. A full job also writes a queue body and a Horizon record, reserves and acknowledges work, updates progress and returns the completed dashboard payload. Those phases account for most bytes.

Compared with `7f55613`, `1cdf5da` with IQ3 off saved **172–181 bytes per job on the replica link** and about 26–27 bytes per job on the application link. That reduced full-job replication traffic by 0.15–3.46% across the six inputs. The 79% reduction for moving two batches of IDs applies to that step alone.

For large encrypted jobs, [packing the encrypted command](Encryption.md#pack-encrypted-commands) made a bigger difference. On the same `1cdf5da` build, enabling IQ3 saved 39.7% of application traffic and 37.4% of replication traffic for a 64 KiB catalog field. For mixed content those savings reached 42.7% and 42.0%. **Upgrade every reader before enabling IQ3 writes.** Older workers can quarantine an IQ3 frame.

## Median bytes per job

Each row compares v0.3.0 with `1cdf5da`. IQ3 is off except where marked. Changes use the unrounded medians. The [CSV](../results/replication.csv) includes the intermediate revision, packing-only comparisons and the enqueue, processing and dashboard phases.

| Field | Command | Application B/job | Change | Replication B/job | Change |
| --- | --- | ---: | ---: | ---: | ---: |
| 256 B catalog | Plain | 8,428 → 8,001 | −5.07% | 5,442 → 5,060 | −7.03% |
| 256 B catalog | Encrypted | 10,733 → 10,301 | −4.02% | 6,362 → 5,980 | −6.00% |
| 256 B catalog | Encrypted, IQ3 | 10,733 → 8,864 | −17.42% | 6,362 → 5,403 | −15.07% |
| 64 KiB catalog | Plain | 44,066 → 43,581 | −1.10% | 19,697 → 19,319 | −1.92% |
| 64 KiB catalog | Encrypted | 76,663 → 76,122 | −0.71% | 32,733 → 32,360 | −1.14% |
| 64 KiB catalog | Encrypted, IQ3 | 76,663 → 45,907 | −40.12% | 32,733 → 20,250 | −38.14% |
| 64 KiB mixed | Plain | 161,197 → 160,477 | −0.45% | 66,549 → 66,172 | −0.57% |
| 64 KiB mixed | Encrypted | 284,663 → 283,706 | −0.34% | 115,933 → 115,560 | −0.32% |
| 64 KiB mixed | Encrypted, IQ3 | 284,663 → 162,682 | −42.85% | 115,933 → 67,053 | −42.16% |

## What the two links measure

- **Application** sums requests and replies on Laravel’s Redis connections. A separate observer reads `CLIENT LIST ID` counters for the warmed connections. The dashboard phase reads each completed job once in pages of 25.
- **Replication** tracks the change in `master_repl_offset` on a single Redis primary with one live replica. The queue and compact Horizon repository share the primary. This excludes the initial sync and replica acknowledgments. It can include Redis background writes. The ping interval was 300 seconds.
- The measured workload uses `later(0)`, then a real worker, then a history read. Each batch contains 100 jobs at a migration limit of 100. The 2 MiB expanded-body allowance can split larger payloads over multiple calls. There are no monitored tags or retries. Zstd level 3 with a 1,024-byte threshold and encrypted compression are enabled in all versions. The 256-byte field stays uncompressed. The two 64 KiB fields compress. The mixed field alternates catalog text with Base64 text generated from random bytes.
- Each build occupied every position in a rotating order once per input. For each case the table uses the median of three plain or four encrypted batches, 7,500 jobs across all builds. Each phase counts bytes separately. Per-job totals use the median of each batch’s sum divided by 100, so rounded phases may not add exactly.
- After each batch the harness checks job IDs, attempts, command hashes, ordered Horizon events and queue cleanup. It waits for the replica to catch up and checks the completed index, status and exact stored payload for every ID. Verification, preflight and warm-up traffic are outside the reported counters.
- This network-isolated local Docker run used PHP 8.4.23, PhpRedis 6.3.0, Laravel 13.48.0, Horizon 5.52.0 and Redis 8.8.0 over loopback. It measures Redis bytes. TCP/TLS overhead, availability zones, cloud charges, CPU and latency are outside its scope. Count each link only if it crosses the boundary of interest.

## Reproduce

The [raw phase counters](../results/replication.jsonl) contain no job bodies. Rebuild the [summary](../results/replication.csv) offline from the repository root with Python 3.10 or later.

```bash
work=$(mktemp -d)
python3 benchmarks/replication.py results/replication.jsonl "$work/replay.csv"
cmp results/replication.csv "$work/replay.csv"
```

For a fresh run, use a disposable Linux host with the [locked Horizon fixture](../TESTING.md#prepare-the-test-app), PHP 8.4 with Zstd-enabled PhpRedis, Redis 8.8, Bash, GNU patch, taskset and Git. Set `stock` to the absolute fixture path. The local repository needs the three revisions below. The harness checks each snapshot’s source fingerprint. Choose an available CPU in the final command. The Redis processes must have exclusive use of loopback ports 16436 and 16437. **This benchmark repeatedly clears database 0 and the script cache on the primary.** Read both Redis run IDs through private Unix sockets.

```bash
(
set -euo pipefail
work=$(mktemp -d)
for rev in v0.3.0 7f55613 1cdf5da
do
    mkdir "$work/$rev"
    git archive "$rev" src config | tar -x -C "$work/$rev"
done
unset replica
args=(--bind 127.0.0.1 --save '' --appendonly no --dir "$work")
redis-server "${args[@]}" --port 16436 --unixsocket "$work/primary.sock" \
    --repl-ping-replica-period 300 --repl-diskless-sync-delay 0 > "$work/primary.log" &
primary=$!
trap 'kill "$primary" ${replica:-} 2>/dev/null || true' EXIT
sleep 1
run_id() {
    redis-cli -s "$work/$1.sock" info server | tr -d '\r' | sed -n 's/^run_id://p'
}
master_id=$(run_id primary)
test -n "$master_id"
redis-server "${args[@]}" --port 16437 --unixsocket "$work/replica.sock" \
    --replicaof 127.0.0.1 16436 > "$work/replica.log" &
replica=$!
sleep 2
replica_id=$(run_id replica)
test -n "$replica_id"
python3 benchmarks/replication.py "$work/raw.jsonl" "$work/summary.csv" \
    --horizon "$stock" --release "$work/v0.3.0" --prior "$work/7f55613" --current "$work/1cdf5da" \
    --primary-id "$master_id" --replica-id "$replica_id" --cpu 2
echo "$work"
)
```
