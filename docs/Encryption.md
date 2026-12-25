# Compress a field inside an encrypted Laravel job

For an encrypted import, compress the product rows before dispatch. Laravel then encrypts the job with its normal [`ShouldBeEncrypted` mechanism](https://laravel.com/docs/13.x/queues#encrypted-jobs). After Laravel decrypts the command, the handler decodes the rows. The queue driver still skips compression on the ciphertext. This works on v0.2.0 with the standard JSON and ID queue formats.

Use this for large, repetitive fields from a trusted source. **Keep secrets and attacker-controlled data out of the same compression input.** Observers can learn information from changes in compressed length. If the data mixes trust levels, keep compression off for that field. See the [IETF guidance on encryption inputs](https://www.rfc-editor.org/rfc/rfc8725.html#section-3.6).

## Example

Keep the same property name and visibility as the existing job. This job previously stored an array in `$rows`. The widened type accepts both existing arrays and new binary frames.

```php
use IdQueue\Codec;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Queue\Queueable;

final class ImportProducts implements ShouldQueue, ShouldBeEncrypted
{
    use Queueable;

    public array|string $rows;

    public function __construct(array $rows, bool $compress = false)
    {
        $this->rows = $compress
            ? (new Codec('zstd'))->encode(['rows' => $rows])
            : $rows;
    }

    public function handle(): void
    {
        $rows = is_array($this->rows)
            ? $this->rows
            : (new Codec)->decode($this->rows)['rows'];

        // Pass $rows to your existing importer.
    }
}
```

The codec accepts arrays containing scalars and nulls. Extract the needed fields from models or collections first. The defaults use Zstd level 3, a 1,024-byte threshold and a 5% minimum saving. Even when compression would save too little, the result of `encode` is a binary frame. Keep `ShouldBeEncrypted` on the job so Laravel encrypts the binary field before building the JSON envelope.

## Deployment

1. Install the package and Zstd support on every worker, producer and retry host. Set `'required_codecs' => ['zstd']` on ID queue connections. On stock Laravel connections, run `Codec::assertAvailable(['zstd'])` as a deployment check.
2. Deploy the reader with compression disabled. Restart all workers. Verify an existing encrypted job can finish.
3. For a trusted input, dispatch `ImportProducts::dispatch($rows, compress: true)`. To roll back, stop passing `true`. Keep both read paths and the codec until delayed, reserved and retryable jobs with compressed fields have drained.

Laravel encrypts the serialized command. Job names, queue names, tags, dashboards and exception text can expose metadata. Keep sensitive data out of tags, logs and exceptions. The compressed field is decoded inside `handle()` so decoder errors follow normal job retry rules. The queue's missing-codec deferral applies only to the outer frame.

## What the test checks

The [integration test](../tests/encrypted.php) dispatches 600 synthetic product rows, decrypts the queue and Horizon copies with Laravel’s encrypter, releases the job and verifies delivery after retry. Both PhpRedis and Predis returned the original rows. On a standalone Redis instance the ID queue body and compact Horizon payload each fell from 111,378 bytes to 8,492 bytes, a 92.4% reduction. These figures cover stored payloads only. Results depend on the data and exclude Redis metadata and network overhead.
