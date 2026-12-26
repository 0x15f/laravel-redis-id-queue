# Encrypted jobs without changing job classes

Use the standard Laravel [`ShouldBeEncrypted` interface](https://laravel.com/docs/13.x/queues#encrypted-jobs) or Laravel’s existing `shouldBeEncrypted` property. No custom handler, middleware or serialized property is required. Keep your job’s original class, fields, constructor and dispatch call.

```dotenv
ID_QUEUE_MODE=legacy
ID_QUEUE_CODEC=zstd
ID_QUEUE_COMPRESS_ENCRYPTED=true
```

After every reader runs v0.3 or newer, switch `ID_QUEUE_MODE` to `id`. This enables ID writes and compact Horizon storage. With manual connections, set `'compress_encrypted' => true` on each eligible driver. Setting it back to false stops new compression while existing frames remain readable.

## Data flow

1. Laravel builds and encrypts its normal queue command. Application queueing events receive the ordinary encrypted payload.
2. For an eligible ID write, the driver uses Laravel’s encrypter to authenticate and decrypt the serialized command. It compresses those bytes, encrypts the compressed result through the same encrypter and keeps it only if the full envelope saves at least 5%. The driver never instantiates the job during compression.
3. Redis stores the encrypted command inside a versioned queue frame. Compact Horizon history receives the same encoded frame. Small or incompressible commands retain their original encryption.
4. On read, Laravel authenticates the encrypted frame before decompression. The driver restores Laravel’s native encrypted command representation. Standard workers, failed-job providers, Horizon and `queue:retry` use their normal interfaces. Fresh encryption means the ciphertext can differ between reads.

The extra encryption operations have a CPU and memory cost. Compare [measured costs by size](EncryptedBenchmarks.md). Zstd uses level 3. LZ4 is also supported. The threshold defaults to 1,024 bytes and the 32 MiB limit applies to the original serialized queue envelope.

## Pack encrypted commands

Laravel wraps ciphertext in Base64 inside a second Base64-encoded JSON object. When `pack_encrypted` is enabled, the driver stores the ciphertext as binary and keeps the surrounding JSON bytes, including the IV, MAC and tag. It [checks both Base64 layers](CommandEncoding.md) so rebuilding the command reproduces the encrypted input byte for byte. Laravel still handles encryption and authentication. The IQ3 frame checksum detects accidental corruption and provides no authentication.

The setting is off by default and applies to new ID queue writes and their compact Horizon records. It works independently of `compress_encrypted`.

- **Pack only** to remove encoding overhead without touching plaintext. Small jobs and incompressible inputs can benefit. Ciphertext length remains visible.
- **Pack and compress** to run the [compression steps](#data-flow) first. If compression is skipped or saves too little, the driver can still pack the original encrypted command.
- **Exclude a job** via `exclude_encrypted` to skip both operations. An unfamiliar encryption format, a failed round trip or less than 5% additional savings leaves the older representation in place. The 32 MiB expanded size limit still applies.

In [27,000 encrypted jobs](PackedBenchmarks.md) with encrypted compression enabled throughout, packing reduced median queue and Horizon traffic by 39.4% versus the same code with packing off. The extra conversion can slow individual jobs. For [64 KiB catalog fields](PackOnly.md), combining both options reduced traffic by about 92% compared with v0.3.0 **with encrypted compression off**. Pseudorandom binary data saved about 43–44% either way.

### Deploy readers first

1. Leave `ID_QUEUE_PACK_ENCRYPTED=false` while upgrading every process sharing jobs or history, including dispatchers, workers, schedulers, dashboard servers, other applications, maintenance and retry commands. **v0.3.0 cannot read IQ3 and may quarantine a packed job.** New readers still handle IQ1 and IQ2. The [migration settings](Migration.md) control legacy JSON consumption separately.
2. Rebuild cached configuration and restart long-lived processes. Run `php artisan id-queue:check redis --queue=orders` with your connection and queue on each deployment. Confirm `readable_frame_versions` includes 3. This check describes the current process only. When either option is on, `packable_envelope` tests a sample from the configured encrypter. A false result means its representation is unsuitable for packing. With both off the probe is null.
3. Enable `ID_QUEUE_PACK_ENCRYPTED=true` or set `'pack_encrypted' => true` on a manual connection. Add the setting to any previously published configuration file. Rebuild configuration, restart processes and verify the effective `pack_encrypted` setting. Check job age, failures, quarantine, memory, traffic and CPU against an equivalent workload before expanding rollout.

**Rollback** by turning off packing and refreshing configuration and processes again. Existing entries stay in IQ3. Keep IQ3 readers, codecs and previous application keys until ready, delayed and reserved jobs, mirrors, receipts, quarantine, retries and retained Horizon history (including failed and monitored jobs) have drained or expired. A queue with zero ready jobs is insufficient evidence for a downgrade.

## Which jobs to exclude

Compression is disabled for encrypted jobs by default. Compressed length can reveal information if an observer can influence part of the input and measure the result. Keep secrets and attacker-controlled input out of the same compression context. This includes data nested in serialized properties or chained jobs. See [RFC 8725 §3.6](https://www.rfc-editor.org/rfc/rfc8725.html#section-3.6) for the general risk.

For exceptions, run `php artisan vendor:publish --tag=id-queue-config` and set the following in `config/id-queue.php`.

```php
'exclude_encrypted' => [
    App\Jobs\ProcessPrivateForm::class,
    App\Jobs\SendAccountRecovery::class,
],
```

Matches use the serialized command class or exact display name. For wrappers such as queued listeners, check the actual command name. When in doubt, disable encrypted compression on that connection. Encryption covers the job command. Names, tags, queue identifiers, lengths, exception text and logs can contain metadata.

## Keys and recovery

Keep the same Laravel encrypter, application keys and required codecs on producers, workers, web servers and CLI hosts. Include previous keys during rotation until all older jobs and retained records expire. If a compressed command needs a missing key or decoder, the driver defers reservation by 60 seconds without consuming an attempt. For uncompressed encrypted commands, including packed commands with codec `none`, Laravel decrypts during execution and a key mismatch can consume an attempt. Monitor job age and error logs. A dashboard read can also fail if the reader cannot decrypt an old frame.

Existing JSON jobs and version 1 frames remain readable. Version 2 frames require upgraded readers, even if new compression is later disabled. Follow [the rollout and rollback procedure](Migration.md). The [transparent compression tests](../tests/transparent.php) cover both encryption declarations, key rotation, wrong-key deferral, uncompressed fallbacks, exclusion rules, releases, retries, receipts and dashboard reads.
