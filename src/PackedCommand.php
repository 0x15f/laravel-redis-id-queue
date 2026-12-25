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
        $json = base64_decode($command);
        if ($json === false || ! str_starts_with($json, '{"iv":"')) {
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

        $value = base64_decode(substr($json, $start, $end - $start));
        if ($value === false || $value === '') {
            return null;
        }

        $parts = [substr($json, 0, $start), $value, substr($json, $end)];
        unset($json);

        // Preserve custom and noncanonical input exactly or use the old format.
        return self::render($parts) === $command ? $parts : null;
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
        $expanded = $bodySize - strlen(serialize($parts)) + $size + strlen((string) $size) + 6;
        if ($size > $limit || $expanded > $limit || ($exact && $expanded !== $limit)) {
            throw new LengthException('Unexpected packed payload size.');
        }

        return self::render($parts);
    }

    private static function render(#[\SensitiveParameter] array $parts): string
    {
        return base64_encode($parts[0].base64_encode($parts[1]).$parts[2]);
    }
}
