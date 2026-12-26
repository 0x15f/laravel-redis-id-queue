<?php

declare(strict_types=1);

namespace IdQueue;

use Laravel\Horizon\JobPayload;
use ReflectionClass;
use ReflectionReference;

/**
 * An event's raw JSON is a snapshot, independent of later changes to decoded.
 * Only the large command string can wait. Encode all other fields now, using
 * the producer's precision and the event's original escaping rules.
 *
 * @internal
 */
final class EventJson
{
    private ?string $value = null;

    private function __construct(
        private readonly string $metadata,
        private readonly int $offset,
        private readonly string $command,
        private readonly int $flags,
    ) {
    }

    /**
     * Encode a validated queue payload for Laravel and Horizon. A large
     * encrypted command often consists entirely of JSON-safe ASCII. In
     * that case encode just the metadata and copy the command into place.
     */
    public static function encode(#[\SensitiveParameter] array $data, bool $throw = true): string|false
    {
        // Dispatch needs json_last_error() to construct Laravel's InvalidPayloadException.
        $flags = JSON_UNESCAPED_UNICODE | ($throw ? JSON_THROW_ON_ERROR : 0);
        $command = $data['data']['command'] ?? null;
        if (is_string($command) && strlen($command) >= 16384 && ! str_starts_with($command, 'O:')
            && is_array($data['data'])
            && ! ReflectionReference::fromArrayElement($data, 'data')
            && ! ReflectionReference::fromArrayElement($data['data'], 'command')
            && self::canCopy($command)) {
            $data['data']['command'] = '';
            $metadata = json_encode($data, $flags);
            if ($metadata === false) {
                return false;
            }
            $marker = '"command":""';
            $start = strpos($metadata, $marker);
            if ($start !== false && strpos($metadata, $marker, $start + 1) === false) {
                return substr_replace($metadata, $command, $start + strlen($marker) - 1, 0);
            }

            // Another command field from a payload hook made the slot ambiguous.
            $data['data']['command'] = $command;
        }

        return json_encode($data, $flags);
    }

    private static function canCopy(#[\SensitiveParameter] string $command): bool
    {
        // A slash is the only Base64 character normally escaped by JSON.
        return ! str_contains($command, '/') && PackedCommand::decodeBase64($command) !== null;
    }

    public static function capture(#[\SensitiveParameter] array $data, int $flags = 0): ?self
    {
        $command = $data['data']['command'] ?? null;
        if (PHP_VERSION_ID < 80400 || ! is_string($command) || strlen($command) < 16384
            || ! is_array($data['data']) || ReflectionReference::fromArrayElement($data, 'data')
            || ReflectionReference::fromArrayElement($data['data'], 'command')
            || ! mb_check_encoding($command, 'UTF-8')) {
            return null;
        }

        $data['data']['command'] = null;
        $metadata = json_encode($data, $flags);
        // A second command field from a payload hook makes the slot ambiguous.
        // Use ordinary eager encoding in that case.
        $marker = '"command":null';
        if ($metadata === false || ($start = strpos($metadata, $marker)) === false
            || strpos($metadata, $marker, $start + 1) !== false) {
            return null;
        }

        return new self($metadata, $start + strlen($marker) - 4, $command, $flags);
    }

    public function value(): string
    {
        if ($this->value !== null) {
            return $this->value;
        }

        if (! ($this->flags & JSON_NUMERIC_CHECK) && ! str_starts_with($this->command, 'O:')
            && self::canCopy($this->command)) {
            // Replace null with the quotes before inserting the command so
            // materialization needs only one command-sized output buffer.
            $metadata = substr_replace($this->metadata, '""', $this->offset, 4);

            return $this->value = substr_replace($metadata, $this->command, $this->offset + 1, 0);
        }

        return $this->value = substr_replace(
            $this->metadata, json_encode($this->command, $this->flags | JSON_THROW_ON_ERROR), $this->offset, 4
        );
    }

    public function pushed(array $decoded): JobPayload
    {
        return $this->payload(JobPayload::class, ['decoded' => $decoded]);
    }

    public function dashboard(
        array $decoded,
        string $connectionName,
        string $queueName,
        ?string $frame = null,
        bool $rawDispatch = false,
    ): DashboardPayload {
        return $this->payload(DashboardPayload::class, [
            'decoded' => $decoded,
            'pendingKey' => null,
            'connectionName' => $connectionName,
            'queueName' => $queueName,
            'frame' => $frame,
            'rawDispatch' => $rawDispatch,
        ]);
    }

    private function payload(string $class, array $properties): JobPayload
    {
        // PHP 8.4 only. Preserve Horizon's real public property, event class,
        // clone and serialization behavior. No job, container or worker is captured.
        $type = new ReflectionClass($class);
        $payload = $type->newLazyGhost(function (JobPayload $payload): void {
            $payload->value = $this->value();
        });
        foreach ($properties as $name => $value) {
            $type->getProperty($name)->setRawValueWithoutLazyInitialization($payload, $value);
        }

        return $payload;
    }
}
