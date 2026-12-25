# Cost of a Horizon tag lookup

Both clients used 188 Redis protocol bytes to check three tags against a set of 4,096 monitored tags, down from 86,075 bytes in v0.3.0. Against 131,072 monitored tags, the same lookup fell from 2,752,573 to 190 bytes (99.9931% less). This measures a single call to `HorizonTags::monitored()`. A complete job includes other operations, and most installations have much smaller monitoring sets. See the [queue and dashboard benchmarks](Dispatch.md#tagged-jobs-with-zero-matches) for end-to-end results.

## How it works

Jobs without tags still skip the monitoring read. For tagged jobs, the repository stores a size hint to choose a query. Each lookup reads Redis again, so changes made by another process apply immediately. If the previous set had fewer than 256 members, a lookup uses Horizon’s `SMEMBERS` query. Larger sets use one Lua call with `SCARD` and one `SISMEMBER` per tag, returning only the cardinality and matching positions. This preserves keys, duplicate tags, binary strings and the input order. Redis Cluster routes the script by the single monitoring key.

More than 32 input tags, non-string values or tags over 256 bytes use the full-set read to preserve PHP comparison behavior and bound work in Lua. After a small set grows, one full read may still occur before the hint updates. A Redis ACL that disallows these targeted commands can still use Horizon's `SMEMBERS` path. Use a Redis ACL that permits Horizon to read the monitoring set.

## Measurements

Each cell shows medians in **v0.3.0 → candidate** order. Each lookup checks three tags with associative keys, two copies of a single matching tag and one miss. The empty set returns no matches. PHP memory is the incremental allocator peak for a batch after three warm-up calls. Redis traffic counts requests and replies, excluding TCP and TLS. Redis CPU includes background work and metering. The [raw batches](../results/tags.jsonl) include exact iteration counts and hashes of the tag repository source.

| Client | Monitored tags | Bytes/call | PHP µs/call | Redis µs/call | Calls/s | PHP peak bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| phpredis | 0 | 56 → 56 | 5.33 → 5.24 | 6.13 → 6.29 | 88,746 → 87,505 | 568 → 568 |
| phpredis | 1 | 77 → 77 | 5.43 → 5.57 | 6.15 → 6.69 | 86,941 → 82,221 | 864 → 864 |
| phpredis | 16 | 393 → 393 | 6.26 → 6.29 | 6.57 → 6.70 | 79,024 → 77,574 | 2,320 → 2,320 |
| phpredis | 64 | 1,401 → 1,401 | 9.10 → 9.74 | 7.17 → 7.56 | 61,865 → 58,096 | 7,504 → 7,504 |
| phpredis | 256 | 5,434 → 187 | 24.87 → 5.66 | 11.89 → 10.91 | 27,364 → 61,306 | 33,360 → 808 |
| phpredis | 4096 | 86,075 → 188 | 625.05 → 5.82 | 171.59 → 11.46 | 1,260 → 60,075 | 402,000 → 808 |
| phpredis | 65536 | 1,376,316 → 189 | 15,071.38 → 6.09 | 6,286.22 → 14.69 | 47 → 60,535 | 6,300,264 → 808 |
| phpredis | 131072 | 2,752,573 → 190 | 30,867.88 → 6.88 | 15,539.38 → 20.75 | 22 → 59,790 | 12,591,744 → 808 |
| predis | 0 | 56 → 56 | 8.65 → 7.39 | 7.03 → 6.35 | 64,612 → 73,251 | 2,344 → 2,344 |
| predis | 1 | 77 → 77 | 8.68 → 8.33 | 6.61 → 6.37 | 65,799 → 68,560 | 2,856 → 2,856 |
| predis | 16 | 393 → 393 | 16.48 → 21.84 | 6.43 → 8.09 | 43,936 → 33,854 | 3,952 → 3,952 |
| predis | 64 | 1,401 → 1,401 | 56.46 → 43.16 | 9.78 → 7.42 | 15,090 → 19,813 | 7,504 → 7,504 |
| predis | 256 | 5,434 → 187 | 178.55 → 9.13 | 16.17 → 10.82 | 5,145 → 50,350 | 33,360 → 2,616 |
| predis | 4096 | 86,075 → 188 | 3,036.70 → 8.51 | 211.69 → 10.32 | 308 → 55,221 | 402,000 → 2,616 |
| predis | 65536 | 1,376,316 → 189 | 51,885.50 → 9.28 | 6,956.00 → 15.56 | 17 → 49,280 | 6,300,264 → 2,616 |
| predis | 131072 | 2,752,573 → 190 | 106,274.25 → 10.50 | 16,214.00 → 20.00 | 8 → 47,953 | 12,591,744 → 2,616 |

The 256-member crossover is a heuristic. In an exploratory run, a targeted check against 64 members cost 10.89 µs of Redis CPU on PhpRedis, versus 7.20 µs with the original full read. With the final threshold, the 0–64 member cases used the same warmed Redis command as v0.3.0. Timings still varied. For 16 monitored tags, Predis PHP CPU rose from 16.48 to 21.84 µs and throughput fell 23%. Repeat the test on representative hardware before changing capacity.

### Startup cost

A fresh repository tries the targeted lookup on its first eligible call so a large existing set need not be downloaded. Against an empty set this costs more bandwidth. In a [single startup probe per client and state](../results/tags-startup.jsonl), both clients used **177 bytes** with the script loaded on Redis, or **706 bytes** after flushing the script cache, versus **56 bytes** on v0.3.0. The next lookup on the same repository used 56 bytes. This matters for short-lived request processes. Each process can encounter this first-call cost independently. Startup CPU and memory include class loading in this isolated test.

### Workload

PHP 8.4.29 and Redis 8.12.2 ran on the same logical CPU on a shared Linux host, using Laravel 13.48, Horizon 5.52, PhpRedis 6.3 and Predis 3.8.2. Four paired runs per client alternated version order. Each warmed batch performed 8 to 1,000 checks, using fewer iterations for very large sets. The largest-set throughput and CPU figures are sensitive to short measurement periods. Every call verified exact keys and values. This fixture uses fixed-length tags, one host and a direct repository call. It excludes handling jobs, updating tag indexes and reading the dashboard.

## Reproduce

Use the [locked Horizon checkout](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Use a disposable Linux host with Docker, Git, Bash and taskset. Ensure port 16416 and logical CPU 1 are available. The startup check flushes the isolated container's script cache. Run from the repository root.

```bash
set -euo pipefail
work=$(mktemp -d)
baseline="$work/baseline"
git clone --branch v0.3.0 --depth 1 https://github.com/0x15f/laravel-redis-id-queue.git "$baseline"
container=$(docker run -d --rm --network host --cpuset-cpus 1 \
    redis@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2 \
    redis-server --port 16416 --bind 127.0.0.1 --save '' --appendonly no)
trap 'docker rm -f "$container" >/dev/null 2>&1 || true' EXIT
sleep 1
run=$(docker exec "$container" redis-cli -p 16416 info server|tr -d '\r'|sed -n 's/^run_id://p')
test -n "$run"
for repeat in 1 2 3 4; do
    order='v0.3.0 candidate'
    if (( repeat % 2 == 0 )); then order='candidate v0.3.0'; fi
    for client in phpredis predis; do
        for variant in $order; do
            root=.
            if [ "$variant" = v0.3.0 ]; then root="$baseline"; fi
            taskset -c 1 php benchmarks/tags.php "$root" "$stock" "$client" "$run" "$variant" "$repeat"
        done
    done
done > "$work/tags.jsonl"
for client in phpredis predis; do
    docker exec "$container" redis-cli -p 16416 SCRIPT FLUSH >/dev/null
    taskset -c 1 php benchmarks/tags.php "$baseline" "$stock" "$client" "$run" v0.3.0 1 --first
    taskset -c 1 php benchmarks/tags.php . "$stock" "$client" "$run" cold 1 --first
    taskset -c 1 php benchmarks/tags.php . "$stock" "$client" "$run" loaded 1 --first
done > "$work/tags-startup.jsonl"
echo "$work"
```

To regenerate the table from the published measurements, use Python 3 in the repository root.

```sh
python3 - <<'PY'
from pathlib import Path
from statistics import median
import json
rows=[json.loads(x) for x in Path('results/tags.jsonl').read_text().splitlines()]
assert len(rows)==128
for client in ['phpredis','predis']:
 for n in [0,1,16,64,256,4096,65536,131072]:
  cells=[client,str(n)]
  for key in ['traffic_B','php_us','redis_us','calls_s','php_peak_B']:
   a,b=[median(row[key] for row in rows if row['variant']==v and row['client']==client and row['set_size']==n) for v in ['v0.3.0','candidate']]
   if key in ('calls_s','traffic_B','php_peak_B'):
    cells.append(f'{a:,.0f} → {b:,.0f}')
   else:
    cells.append(f'{a:,.2f} → {b:,.2f}')
  print('| '+' | '.join(cells)+' |')
PY
```
