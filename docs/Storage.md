# Mirrored job bodies

Enable mirroring on connections where the cost of losing queued work outweighs the extra Redis memory. Add one option to your `redis-id` or `horizon-id` connection in `config/queue.php`.

```php
'mirror_bodies' => true,
```

The default is `false`. Upgrade every worker before enabling this on producers. Older package versions can leave mirrors behind when they finish a job. Refresh cached configuration and restart workers after a change.

## Cost

Dispatch sends the encoded payload to Redis once. The push script writes it into two hashes, `:bodies` and `:mirror`. Budget for one extra copy of each **queued** body plus hash overhead. This also increases replication and persistence traffic. Horizon history has its own lifetime and remains separate.

On Redis Cluster the two keys share the queue's hash slot so one Lua script can update both. A lost or damaged hash can be repaired from the surviving copy. Both copies can disappear if the shard is lost. Keep persistence, replicas, backups and a `noeviction` policy. The ready list, reservation state and other queue metadata remain essential.

## What happens on reservation

| Condition | Worker behavior |
| --- | --- |
| Primary hash or field missing | Redis restores that job from the mirror and proceeds with the original attempt count. |
| Frame fails validation | The worker validates the mirror, checks its lease token, then repairs the primary before running the job. |
| Mirror missing, primary present | A worker with mirroring enabled seeds the missing mirror on reservation. This also covers jobs queued before rollout. |
| Missing codec | The worker defers the intact job for 60 seconds without charging an attempt. Install the required extension before restarting it. |
| Both copies unreadable | The worker moves the damaged primary to `:quarantine` and raises an exception. |
| Both copies missing | Redis records the internal ID with an empty value in `:quarantine`. The worker reports the error and subsequent polls can reach the next job. |

Repair happens one reservation at a time. A delayed or idle job queued before rollout stays unprotected until its first mirrored reservation. Inspection and migration can fall back to a missing primary's mirror. Invalid frames can still fail inspection until a worker repairs them.

## Monitoring and rollback

Monitor `HLEN` on `:quarantine`. For a fully mirrored queue, compare `HLEN` of `:bodies` and `:mirror`. Persistent differences can indicate a lost hash, mixed deployment or a backlog from before rollout. Counts sampled separately can briefly differ under load.

To disable new mirrors, set `mirror_bodies` to `false`. Current readers still recover from existing copies and delete them on acknowledgement or quarantine. Clearing a queue removes both live hashes and preserves quarantine. Do not delete a mirror manually during a rollback.

When no valid body survives, use the original application records to reconstruct the work. Check for previous effects before dispatching it again. See [queue operations](../OPERATIONS.md) for the key layout.

## Queue transitions and worker memory

Redis runs Lua scripts without interleaving other commands. A script error can still leave earlier writes in place. The driver checks destination types before changing queue membership and writes a delayed or ready ID before removing its previous reservation. If Redis reports a wrong key type, stop competing writers and inspect the affected namespace before retrying. Reserve separate prefixes for different applications.

Each worker poll migrates up to `migration_batch_size` due jobs from each of the delayed and reserved sets. Horizon needs their payloads for its migration event, so the driver also budgets 2 MiB per set, counting the larger of each frame’s encoded and declared uncompressed lengths. Each set can still return one oversized job to keep both queues moving. The budget limits batch size. It cannot cap PHP memory during decoding or JSON expansion. Size workers for the largest job you accept and its temporary copies.
