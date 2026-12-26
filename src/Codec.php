<?php

namespace IdQueue;

use Illuminate\Contracts\Encryption\Encrypter;
use InvalidArgumentException;
use LengthException;
use Redis;
use RedisException;
use RuntimeException;
use UnexpectedValueException;

final class Codec
{
    // Magic + version, codec byte, big-endian expanded size and CRC32.
    // IQ3 includes the first eight header bytes in its checksum.
    private const MAGIC = "IQ\x01";
    private const ENCRYPTED = "IQ\x02";
    private const PACKED = "IQ\x03";
    private const POSITIONAL = "IQ\x04";
    private const DEFAULTS = "IQ\x05";
    private const HEADER = 12;
    private const CODECS = ['none', 'zstd', 'lz4'];
    private const LIMIT = 32 * 1024 * 1024;
    private const DEPTH = 64;

    private ?Redis $zstd = null;

    public function __construct(
        private readonly string $codec = 'zstd',
        private readonly int $threshold = 1024,
        private readonly bool $compressEncrypted = false,
        private readonly array $excludeEncrypted = [],
        private readonly bool $packEncrypted = false,
        private readonly bool $compactMetadata = false,
        private readonly bool $compactDefaults = false,
    ) {
        if (! in_array($codec, self::CODECS, true) || $threshold < 0) {
            throw new InvalidArgumentException('Invalid queue codec or threshold.');
        }
    }

    public static function forConnection(array $config): self
    {
        $encrypted = $config['compress_encrypted'] ?? false;
        if (! is_bool($encrypted)) {
            throw new InvalidArgumentException('compress_encrypted must be a boolean.');
        }

        $pack = $config['pack_encrypted'] ?? false;
        if (! is_bool($pack)) {
            throw new InvalidArgumentException('pack_encrypted must be a boolean.');
        }

        $metadata = $config['compact_metadata'] ?? false;
        if (! is_bool($metadata)) {
            throw new InvalidArgumentException('compact_metadata must be a boolean.');
        }
        $defaults = $config['compact_defaults'] ?? false;
        if (! is_bool($defaults)) {
            throw new InvalidArgumentException('compact_defaults must be a boolean.');
        }
        $exclude = $config['exclude_encrypted'] ?? [];
        if (! is_array($exclude) || ! array_is_list($exclude) || count(array_filter($exclude, 'is_string')) !== count($exclude)) {
            throw new InvalidArgumentException('exclude_encrypted must be a list of job classes.');
        }

        return new self($config['codec'] ?? 'zstd', $config['threshold'] ?? 1024, $encrypted, $exclude, $pack, $metadata, $defaults);
    }

    /**
     * Verify every format that a worker may encounter before reserving jobs.
     *
     * @param  list<string>  $codecs
     */
    public static function assertAvailable(array $codecs): void
    {
        if (! array_is_list($codecs)) {
            throw new InvalidArgumentException('required_codecs must be a list of queue codecs.');
        }

        foreach ($codecs as $name) {
            if (! in_array($name, self::CODECS, true)) {
                throw new InvalidArgumentException('Each entry in required_codecs must be zstd, lz4 or none.');
            }

            try {
                $codec = new self($name, 0);
                $probe = ['body' => str_repeat("probe\x00\xff", 256)];
                $frame = $codec->encode($probe);

                if (self::compression($frame) !== $name || $codec->decode($frame) !== $probe) {
                    throw new RuntimeException('The compression round trip failed.');
                }
            } catch (\Throwable $e) {
                throw new RuntimeException("Required queue codec [$name] is unavailable. ".$e->getMessage(), 0, $e);
            }
        }
    }

    public function encode(#[\SensitiveParameter] array $payload): string
    {
        self::validate($payload);
        $layout = $this->compactMetadata || $this->compactDefaults
            ? Metadata::layout($payload, $this->compactDefaults, $this->compactMetadata) : null;
        if ($layout !== null && self::hasReferences($payload)) {
            $layout = null;
        }
        $encrypted = ($payload['job'] ?? null) === 'Illuminate\Queue\CallQueuedHandler@call'
            && ! str_starts_with($payload['data']['command'] ?? '', 'O:');

        $compress = $encrypted && $this->compressEncrypted && $this->codec !== 'none'
            && is_string($payload['data']['command'] ?? null) && strlen($payload['data']['command']) >= $this->threshold;
        if ($encrypted && ($compress || $this->packEncrypted)
            && ! in_array($payload['data']['commandName'] ?? null, $this->excludeEncrypted, true)
            && ! in_array($payload['displayName'] ?? null, $this->excludeEncrypted, true)
            && is_string($payload['data']['command'] ?? null)) {
            $size = self::expandedSize($payload);
            self::checkSize($size);
            if ($compress) {
                $frame = $this->encodeEncrypted($payload, $size, $layout);
                if ($frame !== null) {
                    return $frame;
                }
            }

            if ($this->packEncrypted) {
                $frame = $this->packedFrame($payload, $size, "\x00", $size, $layout);
                if ($frame !== null) {
                    return $frame;
                }
            }
        }

        $raw = $layout === null ? serialize($payload) : Metadata::encode($payload, $layout);
        $size = strlen($raw) + ($layout === null ? 0 : Metadata::overhead($layout));
        self::checkSize($size);

        if ($size >= $this->threshold && ! $encrypted && $this->codec !== 'none') {
            $frame = $this->compressedFrame($raw, $layout);
            if ($frame !== null) {
                return $frame;
            }
        }

        return $layout === null
            ? self::MAGIC."\x00".pack('NN', $size, crc32($raw)).$raw
            : self::positional($layout | 1, "\x00", $size, $raw);
    }

    private static function expandedSize(#[\SensitiveParameter] array $payload): int
    {
        // References can change the serialized layout. Laravel normally
        // supplies plain arrays decoded from JSON, without references.
        if (\ReflectionReference::fromArrayElement($payload, 'data')
            || \ReflectionReference::fromArrayElement($payload['data'], 'command')) {
            return strlen(serialize($payload));
        }

        // PHP stores each string with its decimal byte count. Substituting
        // an empty string lets us account for the bytes and extra digits
        // without copying the original ciphertext before decrypting it.
        $length = strlen($payload['data']['command']);
        $payload['data']['command'] = '';

        return strlen(serialize($payload)) + $length + strlen((string) $length) - 1;
    }

    private static function checkSize(int $size): void
    {
        if ($size > self::LIMIT) {
            throw new LengthException('Queue payload exceeds 32 MiB.');
        }
    }

    private function compressedFrame(#[\SensitiveParameter] string $raw, ?int $layout = null): ?string
    {
        $size = strlen($raw);
        $packed = $this->codec === 'zstd'
            ? $this->zstd()->_compress($raw)
            : $this->lz4Compress($raw);

        // Release discarded compressed bytes before constructing an IQ1
        // fallback. An inner encrypted command never needs that fallback.
        if ((self::HEADER + strlen($packed)) * 100 > $size * 95) {
            return null;
        }

        $codec = chr(array_search($this->codec, self::CODECS, true));

        return $layout === null
            ? self::MAGIC.$codec.pack('NN', $size, crc32($raw)).$packed
            : self::positional($layout | 1, $codec, $size + Metadata::overhead($layout), $raw, $packed);
    }

    // Preserve the expanded length at offset four for Redis migration budgets.
    // Cover the layout, command mode and uncompressed values with the CRC.
    private static function positional(int $flags, string $codec, int $size,
        #[\SensitiveParameter] string $raw, #[\SensitiveParameter] ?string $packed = null): string
    {
        $prefix = ($flags & Metadata::DEFAULTS ? self::DEFAULTS : self::POSITIONAL).$codec.pack('N', $size);
        $mode = chr($flags & 255);

        return $prefix.self::checksum($prefix.$mode, $raw).$mode.($packed ?? $raw);
    }

    /**
     * Leave command deserialization to Laravel. Its encrypter authenticates the
     * command before we handle any bytes. The false arguments bypass PHP
     * serialization at both boundaries, preserving Laravel's exact input.
     */
    private function encodeEncrypted(#[\SensitiveParameter] array $payload, int $size, ?int $layout): ?string
    {
        $cipher = app(Encrypter::class);
        $inner = ['bytes' => $cipher->decrypt($payload['data']['command'], false)];
        self::validate($inner);
        $raw = serialize($inner);
        unset($inner);
        self::checkSize(strlen($raw));
        $packed = strlen($raw) >= $this->threshold ? $this->compressedFrame($raw) : null;
        unset($raw);
        if ($packed === null) {
            return null;
        }

        // Replace rather than assign through a possible caller reference.
        $codec = $packed[3];
        $data = array_replace($payload['data'], ['command' => $cipher->encrypt($packed, false)]);
        unset($packed);
        $payload = array_replace($payload, ['data' => $data]);
        unset($data);
        if ($this->packEncrypted) {
            $storedSize = self::expandedSize($payload);
            if ((self::HEADER + $storedSize) * 100 > $size * 95) {
                return null;
            }

            $frame = $this->packedFrame($payload, $size, $codec, $storedSize, $layout);
            if ($frame !== null) {
                return $frame;
            }
        }

        $body = $layout === null ? serialize($payload) : Metadata::encode($payload, $layout);
        $fullSize = strlen($body) + ($layout === null ? 0 : Metadata::overhead($layout));
        if ((self::HEADER + $fullSize) * 100 > $size * 95) {
            return null;
        }

        // Use expanded size for delayed-job migration memory accounting.
        return $layout === null
            ? self::ENCRYPTED.$codec.pack('NN', $size, crc32($body)).$body
            : self::positional($layout | 2, $codec, $size, $body);
    }

    private function packedFrame(#[\SensitiveParameter] array $payload, int $size, string $codec,
        int $storedSize, ?int $layout): ?string
    {
        if (\ReflectionReference::fromArrayElement($payload, 'data')
            || \ReflectionReference::fromArrayElement($payload['data'], 'command')) {
            return null;
        }
        $command = PackedCommand::pack($payload['data']['command']);
        if ($command === null) {
            return null;
        }

        $payload['data']['command'] = $command;
        $body = $layout === null ? serialize($payload) : Metadata::encode($payload, $layout);
        $fullSize = strlen($body) + ($layout === null ? 0 : Metadata::overhead($layout));
        if ((self::HEADER + $fullSize) * 100 > $storedSize * 95) {
            return null;
        }
        if ($layout !== null) {
            return self::positional($layout | 3, $codec, $size, $body);
        }

        // Include the codec in the checksum. A flipped bit must never turn
        // a compressed command into a regular Laravel command or vice versa.
        $prefix = self::PACKED.$codec.pack('N', $size);

        return $prefix.self::checksum($prefix, $body).$body;
    }

    private static function checksum(string $prefix, #[\SensitiveParameter] string $body): string
    {
        $crc = hash_init('crc32b');
        hash_update($crc, $prefix);
        hash_update($crc, $body);

        return hash_final($crc, true);
    }

    private function restoreEncrypted(array $payload, string $codec, ?Encrypter &$cipher, bool &$metadataOnly): array
    {
        if (($payload['job'] ?? null) !== 'Illuminate\Queue\CallQueuedHandler@call'
            || ! is_string($payload['data']['command'] ?? null) || $codec === 'none') {
            throw new UnexpectedValueException('Invalid encrypted command envelope.');
        }

        $cipher = app(Encrypter::class);
        $packed = $cipher->decrypt($payload['data']['command'], false);
        if (! str_starts_with($packed, self::MAGIC) || self::compression($packed) !== $codec) {
            throw new UnexpectedValueException('Invalid encrypted command frame.');
        }

        $data = $this->decode($packed);
        unset($packed);
        if (! is_string($data['bytes'] ?? null)) {
            throw new UnexpectedValueException('Invalid encrypted command body.');
        }

        // Authenticate and validate the inner frame even if the migration
        // listener only needs metadata. Never expose this envelope as a job.
        if (! $metadataOnly || $cipher::class !== \Illuminate\Encryption\Encrypter::class) {
            $metadataOnly = false;
            $payload['data']['command'] = $cipher->encrypt($data['bytes'], false);
        }

        return $payload;
    }

    public static function compression(string $body): string
    {
        if (strlen($body) <= self::HEADER ||
            (! str_starts_with($body, self::MAGIC) && ! str_starts_with($body, self::ENCRYPTED)
                && ! str_starts_with($body, self::PACKED) && ! str_starts_with($body, self::POSITIONAL)
                && ! str_starts_with($body, self::DEFAULTS))) {
            throw new UnexpectedValueException('Invalid queue frame or version.');
        }

        if (str_starts_with($body, self::ENCRYPTED) && $body[3] === "\x00") {
            throw new UnexpectedValueException('An encrypted frame requires a compression codec.');
        }

        return self::CODECS[ord($body[3])] ?? throw new UnexpectedValueException('Unknown queue codec.');
    }

    public function decode(#[\SensitiveParameter] string $bytes): array
    {
        return $this->decodeFrame($bytes);
    }

    /**
     * Return just the fields used by Horizon's migration update. A custom
     * cipher or references require the ordinary, already decoded snapshot.
     *
     * @internal
     * @return array{string, int, string}|null
     */
    public function migrationFields(#[\SensitiveParameter] string $bytes, int $attempts, ?array &$eager): ?array
    {
        $eager = null;
        $metadataOnly = true;
        $value = $this->decodeFrame($bytes, $cipher, $metadataOnly);
        if (! $metadataOnly) {
            $eager = $value;

            return null;
        }

        // Keep eager JSON validation, including UTF-8 in the plain command.
        // The standard cipher's restored command is always ASCII Base64.
        $command = $value['data']['command'];
        if ($cipher === null && ! mb_check_encoding($command, 'UTF-8')) {
            $eager = $value;

            return null;
        }
        unset($value['data']['command']);
        $value['attempts'] = $attempts;
        json_encode($value, JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR);

        return [$value['uuid'] ?? $value['id'], $attempts, $value['pushedAt'] ?? ''];
    }

    /**
     * Keep a private copy-on-write snapshot for one immediate reservation.
     * A listener may edit the event, rotate keys or switch tenants before
     * Redis picks the next job. Never carry this snapshot across polls.
     *
     * @internal
     * @return array{array, ?\Closure}
     */
    public function decodeMigrating(#[\SensitiveParameter] string $bytes): array
    {
        $payload = $this->decodeFrame($bytes, $cipher);
        // Tiny, uncompressed jobs cost less to decode again than to inspect
        // each field and retain a second snapshot through the listener.
        if (($bytes[3] === "\x00" && strlen($bytes) < 4096) || self::hasReferences($payload)) {
            return [$payload, null];
        }

        if ($cipher === null) {
            return [$payload, static fn () => $payload];
        }
        if ($cipher::class !== \Illuminate\Encryption\Encrypter::class) {
            return [$payload, null];
        }

        $keys = $cipher->getAllKeys();
        foreach ($keys as $index => $key) {
            if (! is_string($key) || \ReflectionReference::fromArrayElement($keys, $index)) {
                return [$payload, null];
            }
        }

        return [$payload, static fn () => app(Encrypter::class) === $cipher && $cipher->getAllKeys() === $keys
            ? $payload : null];
    }

    private static function hasReferences(array $payload): bool
    {
        foreach ($payload as $key => $value) {
            if (\ReflectionReference::fromArrayElement($payload, $key)
                || (is_array($value) && self::hasReferences($value))) {
                return true;
            }
        }

        return false;
    }

    private function decodeFrame(#[\SensitiveParameter] string $bytes, ?Encrypter &$cipher = null,
        bool &$metadataOnly = false): array
    {
        $codec = self::compression($bytes);
        ['size' => $size, 'crc' => $crc] = unpack('Nsize/Ncrc', $bytes, 4);

        if ($size < 1 || $size > self::LIMIT || strlen($bytes) > self::HEADER + $size) {
            throw new LengthException('Invalid queue frame length.');
        }

        $layout = null;
        $offset = self::HEADER;
        $overhead = 0;
        $version = ord($bytes[2]);
        if ($version === 4 || $version === 5) {
            $flags = ord($bytes[$offset++]);
            $layout = ($flags & ~3) | ($version === 5 ? Metadata::DEFAULTS : 0);
            $version = $flags & 3;
            $overhead = Metadata::overhead($layout);
            if ($version === 0 || ($version === 2 && $codec === 'none')
                || $size <= $overhead || strlen($bytes) <= $offset || strlen($bytes) - $offset > $size - $overhead) {
                throw new UnexpectedValueException('Invalid positional frame.');
            }
        }
        $body = substr($bytes, $offset);
        $packed = $version === 3;
        $sealed = $packed || $version === 2;
        $raw = $sealed ? $body : match ($codec) {
            'zstd' => $this->zstdDecompress($body, $size - $overhead),
            'lz4' => $this->lz4Decompress($body, $size - $overhead),
            'none' => $body,
        };
        // Drop the compressed slice before unserialize allocates the command.
        unset($body);

        if ($packed || $layout !== null) {
            $prefix = substr($bytes, 0, 8).($layout === null ? '' : $bytes[self::HEADER]);
            $valid = self::checksum($prefix, $raw) === substr($bytes, 8, 4);
        } else {
            $valid = crc32($raw) === $crc;
        }
        if (! $valid || (! $sealed && strlen($raw) + $overhead !== $size)) {
            throw new UnexpectedValueException('Queue frame failed integrity check.');
        }

        // The serialized job command stays opaque until Laravel handles it.
        $payload = @unserialize($raw, ['allowed_classes' => false, 'max_depth' => self::DEPTH]);
        unset($raw);

        if (! is_array($payload)) {
            throw new UnexpectedValueException('Invalid serialized queue payload.');
        }

        self::validate($payload);
        if ($layout !== null) {
            $payload = Metadata::restore($payload, $layout);
        }

        if ($metadataOnly) {
            $metadataOnly = is_string($payload['uuid'] ?? $payload['id'] ?? null)
                && is_string($payload['pushedAt'] ?? '')
                && is_array($payload['data'] ?? null) && ! self::hasReferences($payload)
                && ($packed || is_string($payload['data']['command'] ?? null));
        }

        if ($sealed) {
            if ($packed) {
                if (($payload['job'] ?? null) !== 'Illuminate\Queue\CallQueuedHandler@call') {
                    throw new UnexpectedValueException('Invalid packed queue handler.');
                }
                $payload['data']['command'] = PackedCommand::unpack(
                    $payload['data']['command'] ?? null, strlen($bytes) - $offset + $overhead, $size, $codec === 'none'
                );
                if ($codec === 'none') {
                    return $payload;
                }
            }

            return $this->restoreEncrypted($payload, $codec, $cipher, $metadataOnly);
        }

        return $payload;
    }

    private static function validate(array $data, int $depth = 1): void
    {
        if ($depth > self::DEPTH) {
            throw new LengthException('Queue payload nesting exceeds the limit.');
        }

        foreach ($data as $value) {
            if (is_array($value)) {
                self::validate($value, $depth + 1);
            } elseif (! is_scalar($value) && $value !== null) {
                throw new UnexpectedValueException('Queue metadata must contain only arrays, scalars and null.');
            }
        }
    }

    private function zstd(): Redis
    {
        if ($this->zstd === null) {
            if (! defined('Redis::COMPRESSION_ZSTD') || ! method_exists(Redis::class, '_compress')
                || ! method_exists(Redis::class, '_uncompress')) {
                throw new RuntimeException('Zstd requires PhpRedis with Zstd support.');
            }

            // This isolated codec never connects to a server or changes the transport.
            $helper = new Redis;

            if (! $helper->setOption(Redis::OPT_COMPRESSION, Redis::COMPRESSION_ZSTD)
                || ! $helper->setOption(Redis::OPT_COMPRESSION_LEVEL, 3)) {
                throw new RuntimeException('Could not configure PhpRedis Zstd.');
            }

            $this->zstd = $helper;
        }

        return $this->zstd;
    }

    private function zstdDecompress(string $body, int $size): string
    {
        // PhpRedis allocates from the Zstd frame size. Accept only the known-size
        // frames our one-shot compressor emits, without dictionaries or checksums.
        if (strlen($body) < 10 || ! str_starts_with($body, "\x28\xb5\x2f\xfd")) {
            throw new UnexpectedValueException('Invalid Zstd frame.');
        }

        $declared = match (ord($body[4])) {
            0x20 => ord($body[5]),
            0x60 => unpack('v', $body, 5)[1] + 256,
            0xa0 => unpack('V', $body, 5)[1],
            0x80 => unpack('V', $body, 6)[1],
            default => null,
        };

        if ($declared !== $size) {
            throw new UnexpectedValueException('Invalid Zstd content size.');
        }

        // A worker configuration failure must not mark a valid job as corrupt.
        $helper = $this->zstd();

        try {
            return $helper->_uncompress($body);
        } catch (RedisException $e) {
            throw new UnexpectedValueException('Invalid Zstd payload.', 0, $e);
        }
    }

    private function lz4Compress(#[\SensitiveParameter] string $raw): string
    {
        if (! function_exists('lz4_compress_raw')) {
            throw new RuntimeException('LZ4 requires the PHP LZ4 extension with raw block support.');
        }

        return lz4_compress_raw($raw) ?: throw new RuntimeException('LZ4 compression failed.');
    }

    private function lz4Decompress(string $body, int $size): string
    {
        if (! function_exists('lz4_uncompress_raw')) {
            throw new RuntimeException('LZ4 requires the PHP LZ4 extension with raw block support.');
        }

        return @lz4_uncompress_raw($body, $size) ?: throw new UnexpectedValueException('Invalid LZ4 payload.');
    }
}
