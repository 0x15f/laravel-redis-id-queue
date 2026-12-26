# Successful jobs with Horizon

Across 39,900 verified synthetic jobs we measured dispatch, worker execution, Horizon history and traffic to one Redis replica. The two reference builds are v0.3.0 and `497c9e1`, which already includes [migration payload reuse](Reservations.md). Both use the ID queue and Zstd level 3. The [comparison with Laravel's standard queue](../BENCHMARK.md) answers a different question.

## What changed

* For eligible object dispatches of 4 KiB or more, the producer uses Laravel's encoded payload and appends Horizon's metadata. It falls back to a fresh encode for non-ASCII input, conflicting keys, numeric top-level keys, raw payloads and callbacks deferred to commit. The [event tests](../tests/integration.php) compare the complete JSON with Horizon's default encoding.
* Acknowledging a job skips deleting its mirror when Redis has already verified that the entire mirror hash is empty. A nonempty mirror still gets cleaned up when workers and producers use different settings.
* Horizon's job and queue metrics start a missing counter at zero inside Lua. The script still restores either missing index. The optimization runs only for a matching Horizon metrics script and stock repository. [Tests](../tests/timers.php) check the running average against Horizon.
* Releases, migrations and successful completions leave an unchanged attempt number in place. [History tests](../tests/history.php) check that missing or stale values are still repaired.

These changes require no new keys, job changes or rollout flags. The optional IQ3 measurements below have a separate upgrade requirement.

## Queue results

| Cases | Compared with | Faster cases | Jobs/s | PHP CPU/job | Redis CPU/job | Peak PHP heap | Client bytes/job |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Immediate | v0.3.0 | 16/16 | +20.2% | −15.8% | −12.0% | −19.4% | −5.4% |
| Immediate | `497c9e1` | 12/16 | +2.0% | −2.9% | +0.1% | unchanged | unchanged |
| Delayed and retry | v0.3.0 | 26/28 | +22.8% | −18.4% | −10.6% | −22.5% | −18.6% |
| Delayed and retry | `497c9e1` | 20/28 | +4.9% | −4.8% | −1.8% | unchanged | unchanged |

The main run used 60 jobs per batch and shared the host with other tests on separate Redis instances. The delayed cases include a release and retry, migration limits of one and 100, and four queue-only controls. Each case uses either PhpRedis or Predis and a 256 B, 4 KiB or 64 KiB string field. The drivers skip compression below the 1 KiB threshold.

Compared with v0.3.0, two delayed PhpRedis cases lost throughput. A 256 B plain job without Horizon was 6.0% slower and a batched 64 KiB encrypted mixed job with Horizon was 5.9% slower. Across all 14 encrypted delayed Horizon cases throughput increased 22.8% at the median. Compared with `497c9e1`, the worst immediate case was a plain 4 KiB Predis job (−9.8%). The 256 B queue-only case lost 32.1%. Short batches and host contention limit confidence in individual differences.

Jobs/s and CPU/job cover dispatch and processing. Traffic includes one read of each Horizon record in pages of 25. Heap means the larger of the additional PHP peak during dispatch and processing. It excludes the dashboard read and process RSS. Redis memory deltas use server-wide counters, which vary with allocator and cleanup timing. Compared with v0.3.0, queued Redis memory was down 0.3% for immediate jobs and up 1.2% for delayed jobs at the median. Retained Redis memory rose as much as 36.6% in one small immediate case. Some delayed server deltas were negative. We found no consistent Redis memory reduction.

Each percentage is the median across cases of the change in that case's median, with equal weight for each case. For [immediate PhpRedis](../results/success-phpredis.csv) and [immediate Predis](../results/success-predis.csv), the six repetitions use every order of the three builds. The CSVs also contain paired changes, which can differ.

During the sixth [delayed](../results/success-due.csv) round a Docker pause stretched a sample to 487 seconds. The three cyclic orders (rounds 1, 4 and 5) form a complete balanced set, with each build in each position once. The other three orders are [preserved separately](../results/excluded-due.jsonl) and excluded from the table. Another pause interrupted the larger isolated retest, which is also excluded. Treat the delayed timings as preliminary.

## Where the savings come from

For every successful immediate job, dispatch and processing used **55 Redis operations**, down from 58 in `497c9e1` and 66 in v0.3.0. The count includes commands executed inside Lua. Removing two counter initializations and one empty mirror delete saves server work without reducing the number of network round trips.

[Measured replication](../results/success-replica.csv) fell another 52–53 bytes per delayed job compared with `497c9e1`. The six inputs saved 0.05–1.04% on that link. Application traffic changed by less than two bytes per job. The replica received each write through the full lifecycle, including compact Horizon storage.

For **encrypted 64 KiB fields**, switching on IQ3 in the same build had a larger effect. It saved 39.7% of application traffic and 37.5% of replication traffic for catalog data. Mixed data saved 42.7% and 42.0%. [Upgrade all readers before enabling packed writes](Encryption.md#pack-encrypted-commands) because older readers can quarantine these jobs.

### Building the Horizon event

A [separate PHP 8.5.13 run on macOS](../results/pending-mac.csv) isolated the final JSON construction. Reusing the original string reduced CPU for a 64 KiB catalog field by 72.3% and for mixed data by 69.7%. Each used 240 additional bytes of peak heap. Non-ASCII input still took the normal encode path, within 0.5% of the control across all three sizes. The [earlier Docker run](../results/pending-json.csv) had large timing swings for 1 MiB Unicode data, including a 175% increase at the median. The native run uses a different PHP version and does not rule out a regression in Docker. These figures cover a single step of dispatch.

## Scope and validation

The tests used local network-isolated Docker containers with PHP 8.4.23, Laravel 13.48.0, Horizon 5.52.0, PhpRedis 6.3.0, Predis 3.8.2 and Redis 8.8.0. Queue runs enabled encrypted compression, with no monitored tags. Deferred event JSON, pending frame reuse and IQ3 were off except for the separately labeled IQ3 replica cases. Timing excludes business logic, cross-zone latency, TLS and concurrent saturation. These synthetic measurements cannot predict a production bandwidth bill or establish a 99.99% improvement across workloads.

Both clients passed standalone, three-primary Cluster, migration, history, permissions and memory-pressure checks. The concurrency test completed 400 unique jobs and 100 releases across four consumers with gRPC disabled. A six-node cluster passed planned promotion and primary outage tests with both clients. The outage test used `SHUTDOWN NOSAVE` on the disposable primary after `WAIT`. It does not establish durability for unreplicated writes or prevent duplicated external effects.

## Reproduce

From the package root with Python 3.10 or newer, verify the source fingerprints, rebuild the CSVs and print the comparison table.

```bash
set -eu
work=$(mktemp -d)
for client in phpredis predis
do
    file="success-$client"
    python3 benchmarks/performance.py summarize "results/$file.jsonl" "$work/$file.csv"
    cmp "results/$file.csv" "$work/$file.csv"
done
python3 benchmarks/reservations.py results/success-due.jsonl "$work/due.csv" --reference 497c9e1 --rotation
cmp results/success-due.csv "$work/due.csv"
python3 benchmarks/replication.py results/success-replica.jsonl "$work/replica.csv" \
    --candidate-sha256 4818aab92b206132c4dce2b68ea599141460ef458b13b2d04b42a0fbc46f0cee
cmp results/success-replica.csv "$work/replica.csv"
python3 benchmarks/success.py
```

For fresh measurements on an isolated Linux host, prepare the [locked Horizon app](../TESTING.md#prepare-the-test-app) and set `stock` to its absolute path. Export v0.3.0 and `497c9e1` using the [source preparation steps](Reservations.md#reproduce). PHP used CPU 4 for immediate jobs, CPU 1 for delayed jobs and CPU 2 for replication. The local fixture used dedicated Redis containers in a private network namespace and checked their run IDs before each trial.

```bash
for client in phpredis predis
do
    python3 benchmarks/performance.py run "$stock" "$work/v0.3.0" "$work/$client.jsonl" \
        --previous "$work/497c9e1" --cpu 4 --client "$client" --jobs 60 --reps 6
done
python3 benchmarks/reservations.py "$work/due.jsonl" "$work/due.csv" --reference 497c9e1 --rotation \
    --horizon "$stock" --baseline "$work/v0.3.0" --previous "$work/497c9e1" --cpu 1
taskset -c 2 php -d opcache.enable_cli=0 benchmarks/pending-json.php "$stock" > "$work/pending.csv"
```

Use the [disposable primary and replica setup](Replication.md#reproduce) for the replication run. Pass `--prior "$work/497c9e1" --current . --candidate-sha256 "$(python3 benchmarks/performance.py fingerprint .)"` in place of the older source arguments.
