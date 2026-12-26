<?php

declare(strict_types=1);

namespace IdQueue;

use LengthException;
use UnexpectedValueException;

/**
 * Reversible transport encoding for Laravel's Base64-wrapped JSON. Keep
 * everything surrounding the value byte-for-byte, including the IV, MAC
 * and tag. Only the application encrypter ever interprets those fields.
 *
 * @internal
 */
final class PackedCommand
{
    private const START = '","value":"';
    private const END = '","mac":"';

    public static function pack(#[\SensitiveParameter] string $command): ?array
    {
        $json = self::decodeBase64($command);
        if ($json === null || ! str_starts_with($json, '{"iv":"')) {
            return null;
        }

        $start = strpos($json, self::START);
        $end = strrpos($json, self::END);
        if ($start === false || $end === false) {
            return null;
        }
        $start += strlen(self::START);
        if ($start > 256 || strlen($json) - $end > 256 || $start >= $end) {
            return null;
        }

        $prefix = substr($json, 0, $start);
        $suffix = substr($json, $end);
        $encoded = substr($json, $start, $end - $start);
        unset($json);
        $value = self::decodeBase64($encoded);

        return $value === null ? null : [$prefix, $value, $suffix];
    }

    /** @internal Accept only nonempty input that base64_encode would reproduce exactly. */
    public static function decodeBase64(#[\SensitiveParameter] string $encoded): ?string
    {
        if ($encoded === '' || strlen($encoded) % 4 !== 0) {
            return null;
        }

        // Strict decoding still skips whitespace. Check the exact encoded
        // length and the spelling of any partial group, including padding.
        $decoded = base64_decode($encoded, true);
        if ($decoded === false || strlen($encoded) !== 4 * intdiv(strlen($decoded) + 2, 3)) {
            return null;
        }

        // Only the final quartet can contain unused bits. Re-encode at
        // most two bytes instead of copying the entire encrypted command.
        $tail = strlen($decoded) % 3;
        if ($tail && ! str_ends_with($encoded, base64_encode(substr($decoded, -$tail)))) {
            return null;
        }

        return $decoded;
    }

    public static function unpack(#[\SensitiveParameter] mixed $parts, int $bodySize, int $limit, bool $exact): string
    {
        if (! is_array($parts) || ! array_is_list($parts) || count($parts) !== 3
            || ! is_string($parts[0]) || ! is_string($parts[1]) || ! is_string($parts[2])
            || strlen($parts[0]) > 256 || strlen($parts[2]) > 256 || $parts[1] === ''
            || ! str_starts_with($parts[0], '{"iv":"') || ! str_ends_with($parts[0], self::START)
            || ! str_starts_with($parts[2], self::END)) {
            throw new UnexpectedValueException('Invalid packed command.');
        }

        // Bound both Base64 expansions before allocating either string.
        $length = strlen($parts[0]) + 4 * intdiv(strlen($parts[1]) + 2, 3) + strlen($parts[2]);
        $size = 4 * intdiv($length + 2, 3);
        // Only the command changed. Retain the producer's actual metadata
        // length even when the reader uses different float precision.
        // A serialized string is s:<decimal byte count>:"<bytes>";
        $bytes = strlen($parts[1]);
        // Large strings cannot alias either 256-byte header. Account for
        // their bytes and decimal length without serializing the ciphertext.
        $stored = $bytes > 4096
            ? strlen(serialize([$parts[0], '', $parts[2]])) + $bytes + strlen((string) $bytes) - 1
            : strlen(serialize($parts));
        $expanded = $bodySize - $stored + $size + strlen((string) $size) + 6;
        if ($size > $limit || $expanded > $limit || ($exact && $expanded !== $limit)) {
            throw new LengthException('Unexpected packed payload size.');
        }

        return self::render($parts);
    }

    private static function render(#[\SensitiveParameter] array $parts): string
    {
        $bytes = strlen($parts[1]);
        // Beyond 4 MiB the repeated buffer growth costs more CPU than a single pass.
        if ($bytes < 1048576 || $bytes > 4194304) {
            return base64_encode($parts[0].base64_encode($parts[1]).$parts[2]);
        }

        // Keep both Base64 streams on complete groups of three bytes.
        // Each inner triple adds four bytes to the outer input. Align
        // the prefix once. Split into about twelve chunks to limit both
        // the intermediate strings and the number of reallocations.
        $chunk = 9 * intdiv($bytes, 12 * 9);
        $offset = $chunk + 3 * ((3 - strlen($parts[0]) % 3) % 3);
        $result = base64_encode($parts[0].base64_encode(substr($parts[1], 0, $offset)));
        while ($offset + $chunk < $bytes) {
            $result .= base64_encode(base64_encode(substr($parts[1], $offset, $chunk)));
            $offset += $chunk;
        }
        $result .= base64_encode(base64_encode(substr($parts[1], $offset)).$parts[2]);

        return $result;
    }
}
