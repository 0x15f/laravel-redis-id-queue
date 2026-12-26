<?php

declare(strict_types=1);

namespace IdQueue;

use UnexpectedValueException;

/**
 * Fixed IQ4 wire layouts. Never reorder fields or infer missing values.
 * A different key order, extra hooks or another framework shape uses IQ1–3.
 *
 * @internal
 */
final class Metadata
{
    private const JOB = [
        'uuid', 'displayName', 'job', 'maxTries', 'maxExceptions', 'failOnTimeout',
        'countCrashesAsExceptions', 'backoff', 'timeout', 'retryUntil', 'deleteWhenMissingModels',
        'data', 'createdAt', 'id', 'attempts', 'delay',
    ];
    private const HORIZON = [...self::JOB, 'type', 'tags', 'silenced', 'pushedAt'];
    private const DATA = ['commandName', 'command', 'batchId'];
    // Both layouts put data at the same position in the ordered value list.
    private const DATA_INDEX = 11;

    // Low two bits identify the original command representation (1, 2 or 3).
    private const LAYOUTS = [0 => self::JOB, 4 => self::HORIZON];

    public static function layout(array $payload): ?int
    {
        if (! is_array($payload['data'] ?? null) || array_keys($payload['data']) !== self::DATA) {
            return null;
        }

        return match (array_keys($payload)) {
            self::JOB => 0,
            self::HORIZON => 4,
            default => null,
        };
    }

    public static function encode(#[\SensitiveParameter] array $payload): string
    {
        $values = array_values($payload);
        $values[self::DATA_INDEX] = array_values($payload['data']);

        return serialize($values);
    }

    // The serialized values and their order are unchanged, so the byte
    // difference depends only on the keys, even across PHP float settings.
    public static function overhead(int $layout): int
    {
        static $sizes = [];
        if (! isset($sizes[$layout])) {
            $keys = self::LAYOUTS[$layout] ?? throw new UnexpectedValueException('Unknown IQ4 metadata layout.');
            $sample = array_fill_keys($keys, null);
            $sample['data'] = array_fill_keys(self::DATA, null);
            $sizes[$layout] = strlen(serialize($sample)) - strlen(self::encode($sample));
        }

        return $sizes[$layout];
    }

    public static function restore(#[\SensitiveParameter] array $values, int $layout): array
    {
        $keys = self::LAYOUTS[$layout];
        if (! array_is_list($values) || count($values) !== count($keys)) {
            throw new UnexpectedValueException('Invalid IQ4 job fields.');
        }

        $payload = array_combine($keys, $values);
        $data = $payload['data'];
        if (! is_array($data) || ! array_is_list($data) || count($data) !== count(self::DATA)
            || \ReflectionReference::fromArrayElement($payload, 'data')) {
            throw new UnexpectedValueException('Invalid IQ4 command fields.');
        }
        $payload['data'] = array_combine(self::DATA, $data);

        return $payload;
    }
}
