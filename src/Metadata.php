<?php

declare(strict_types=1);

namespace IdQueue;

use UnexpectedValueException;

/**
 * Fixed IQ4 and IQ5 wire layouts. Match every key in order before omitting it.
 *
 * @internal
 */
final class Metadata
{
    // Internal only. On the wire the frame version distinguishes IQ5 from IQ4.
    public const DEFAULTS = 256;
    private const HANDLER = 'Illuminate\Queue\CallQueuedHandler@call';
    private const JOB12 = [
        'uuid', 'displayName', 'job', 'maxTries', 'maxExceptions', 'failOnTimeout',
        'backoff', 'timeout', 'retryUntil', 'data', 'createdAt', 'id', 'attempts', 'delay',
    ];
    private const HORIZON12 = [...self::JOB12, 'type', 'tags', 'silenced', 'pushedAt'];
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

    public static function layout(array $payload, bool $defaults = false, bool $positional = true): ?int
    {
        if (! is_array($payload['data'] ?? null) || array_keys($payload['data']) !== self::DATA) {
            return null;
        }

        $layout = match (array_keys($payload)) {
            self::JOB => 0,
            self::HORIZON => 4,
            self::JOB12 => 8,
            self::HORIZON12 => 12,
            default => null,
        };
        if ($layout === null) {
            return null;
        }
        if ($defaults && $payload['job'] === self::HANDLER
            && is_string($payload['uuid']) && strlen($payload['uuid']) === 36 && $payload['id'] === $payload['uuid']
            && $payload['attempts'] === 0 && $payload['failOnTimeout'] === false
            && (($layout & 8) || ($payload['countCrashesAsExceptions'] === false && $payload['deleteWhenMissingModels'] === false))
            && (! ($layout & 4) || ($payload['type'] === 'job' && $payload['silenced'] === false))) {
            return self::DEFAULTS | $layout;
        }

        return $positional && $layout < 8 ? $layout : null;
    }

    public static function encode(#[\SensitiveParameter] array $payload, int $layout = 0): string
    {
        if ($layout & self::DEFAULTS) {
            $values = [
                $payload['uuid'], $payload['displayName'], $payload['maxTries'], $payload['maxExceptions'],
                $payload['backoff'], $payload['timeout'], $payload['retryUntil'], array_values($payload['data']),
                $payload['createdAt'], $payload['delay'],
            ];
            if ($layout & 4) {
                $values[] = $payload['tags'];
                $values[] = $payload['pushedAt'];
            }

            return serialize($values);
        }
        $values = array_values($payload);
        $values[self::DATA_INDEX] = array_values($payload['data']);

        return serialize($values);
    }

    // Every omitted value has a fixed serialized length. Use the same
    // reconstruction as the reader to account for the original job size.
    public static function overhead(int $layout): int
    {
        static $sizes = [];
        if (! isset($sizes[$layout])) {
            if ($layout & self::DEFAULTS) {
                if ($layout & ~(self::DEFAULTS | 12)) {
                    throw new UnexpectedValueException('Unknown IQ5 metadata layout.');
                }
                $values = array_fill(0, $layout & 4 ? 12 : 10, null);
                $values[0] = str_repeat('0', 36);
                $values[7] = [null, null, null];

                return $sizes[$layout] = strlen(serialize(self::restore($values, $layout))) - strlen(serialize($values));
            }
            $keys = self::LAYOUTS[$layout] ?? throw new UnexpectedValueException('Unknown IQ4 metadata layout.');
            $sample = array_fill_keys($keys, null);
            $sample['data'] = array_fill_keys(self::DATA, null);
            $sizes[$layout] = strlen(serialize($sample)) - strlen(self::encode($sample));
        }

        return $sizes[$layout];
    }

    public static function restore(#[\SensitiveParameter] array $values, int $layout): array
    {
        if ($layout & self::DEFAULTS) {
            if (! array_is_list($values) || count($values) !== ($layout & 4 ? 12 : 10)
                || ! is_string($values[0]) || strlen($values[0]) !== 36
                || ! is_array($values[7]) || ! array_is_list($values[7]) || count($values[7]) !== 3
                || \ReflectionReference::fromArrayElement($values, 7)) {
                throw new UnexpectedValueException('Invalid IQ5 job fields.');
            }

            $payload = [
                'uuid' => $values[0], 'displayName' => $values[1], 'job' => self::HANDLER,
                'maxTries' => $values[2], 'maxExceptions' => $values[3], 'failOnTimeout' => false,
            ];
            if (! ($layout & 8)) {
                $payload['countCrashesAsExceptions'] = false;
            }
            $payload['backoff'] = $values[4];
            $payload['timeout'] = $values[5];
            $payload['retryUntil'] = $values[6];
            if (! ($layout & 8)) {
                $payload['deleteWhenMissingModels'] = false;
            }
            $payload['data'] = array_combine(self::DATA, $values[7]);
            $payload['createdAt'] = $values[8];
            $payload['id'] = $values[0];
            $payload['attempts'] = 0;
            $payload['delay'] = $values[9];
            if ($layout & 4) {
                $payload['type'] = 'job';
                $payload['tags'] = $values[10];
                $payload['silenced'] = false;
                $payload['pushedAt'] = $values[11];
            }

            return $payload;
        }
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
