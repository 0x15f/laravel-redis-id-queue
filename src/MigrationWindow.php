<?php

declare(strict_types=1);

namespace IdQueue;

use WeakMap;
use WeakReference;

/**
 * One bounded prediction per worker connection. Keep wire bytes outside
 * serializable jobs and queues. Redis still chooses and verifies each body.
 *
 * @internal
 */
final class MigrationWindow
{
    /** @var WeakMap<Codec, self>|null */
    private static ?WeakMap $windows = null;

    private array $frames = [];
    private int $head = 0;
    private int $tail = 0;
    private int $remaining = 1048576;

    private function __construct(
        private string $name,
        private WeakReference $connection,
        private float $until,
    ) {}

    public static function capture(string $name, object $connection, array $moved): ?self
    {
        // The first frame already has a same-poll reuse path.
        $window = new self($name, WeakReference::create($connection), hrtime(true) + 2e9);
        $window->append($moved, 1);

        return $window->frames ? $window : null;
    }

    public function append(array $moved, int $start = 0): void
    {
        // A single poll may hit the migration byte limit. Subsequent polls
        // can add the next chunk without extending the original deadline.
        for ($i = $start, $n = count($moved); $i < $n && $this->tail < 100; $i++) {
            $bytes = strlen($moved[$i][0]);
            if ($bytes < 1024 || $bytes > $this->remaining) {
                $this->remaining = 0;
                break;
            }
            $this->remaining -= $bytes;
            $this->frames[$this->tail++] = $moved[$i][0];
        }
    }

    public static function take(Codec $codec, string $name, object $connection): ?self
    {
        $window = self::$windows[$codec] ?? null;
        if (! $window) {
            return null;
        }

        // Detach before Redis I/O or any reentrant migration listener.
        unset(self::$windows[$codec]);

        return $window->name === $name && $window->connection->get() === $connection
            && hrtime(true) < $window->until ? $window : null;
    }

    public function next(): string
    {
        $frame = $this->frames[$this->head];
        unset($this->frames[$this->head++]);

        return $frame;
    }

    public function keep(Codec $codec): void
    {
        if ($this->frames && hrtime(true) < $this->until) {
            self::$windows ??= new WeakMap;
            self::$windows[$codec] = $this;
        }
    }
}
