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

Keep the same Laravel encrypter, application keys and required codecs on producers, workers, web servers and CLI hosts. Include previous keys during rotation until all older jobs and retained records expire. A key mismatch can defer a job repeatedly. Monitor job age and error logs. A dashboard read can also fail if the reader cannot decrypt an old frame.

Existing JSON jobs and version 1 frames remain readable. Version 2 frames require upgraded readers, even if new compression is later disabled. Follow [the rollout and rollback procedure](Migration.md). The [transparent compression tests](../tests/transparent.php) cover both encryption declarations, key rotation, wrong-key deferral, uncompressed fallbacks, exclusion rules, releases, retries, receipts and dashboard reads.
