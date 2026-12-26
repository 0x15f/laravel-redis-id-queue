<?php

namespace IdQueue;

use Laravel\Horizon\JobPayload;

/**
 * Horizon normally materializes the prepared JSON in set(). Keep just its
 * metadata during compression so the codec can free its temporary buffers
 * before we allocate the event JSON. Listeners receive a normal JobPayload.
 *
 * @internal
 */
final class PendingPayload extends JobPayload
{
    private ?array $appended = null;

    public function set(array $values)
    {
        $before = count($this->decoded);
        $this->decoded = array_merge($this->decoded, $values);
        // A hook may have already supplied tags or another Horizon field.
        // Splicing is safe only for a single merge that added every key.
        $this->appended = $this->appended === null && count($this->decoded) === $before + count($values)
            ? $values : [];

        return $this;
    }

    public function materialize(?string $original = null): JobPayload
    {
        $payload = new JobPayload('{}');
        $payload->decoded = $this->decoded;
        // Laravel uses JSON_UNESCAPED_UNICODE and Horizon uses default flags.
        // ASCII JSON is identical under both. Replace only the closing brace
        // so a large command never needs a second pass through json_encode.
        if ($original !== null && $this->appended && self::ascii($original)) {
            $suffix = json_encode($this->appended);
            $payload->value = $suffix === false ? false : substr_replace($original, ','.substr($suffix, 1), -1);
        } else {
            $payload->value = json_encode($this->decoded);
        }

        return $payload;
    }

    private static function ascii(string $json): bool
    {
        // A non-ASCII field near the start rules out reuse immediately.
        // Check a bounded prefix before walking a large multilingual job.
        if (strlen($json) >= 4096 && preg_match('/[\x80-\xff]/', substr($json, 0, 1024)) !== 0) {
            return false;
        }

        // For valid UTF-8, bytes and code points agree only for ASCII.
        // Native mbstring can count a validated string in blocks. Avoid
        // the cost of the userland polyfill when the extension is absent.
        return extension_loaded('mbstring')
            ? mb_check_encoding($json, 'UTF-8') && mb_strlen($json, 'UTF-8') === strlen($json)
            : preg_match('/[\x80-\xff]/', $json) === 0;
    }
}
