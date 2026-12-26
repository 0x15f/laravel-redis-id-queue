<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Events\Dispatcher;
use Laravel\Horizon\Events\JobPushed;
use Laravel\Horizon\Listeners\StoreMonitoredTags;
use WeakMap;

/** @internal Only the first synchronous listener can use the enqueue-time set check. */
final class InlinePushTags extends StoreMonitoredTags
{
    /** @var WeakMap<JobPushed, InlinePush>|null */
    private static ?WeakMap $pending = null;

    public static function dispatch(object $events, JobPushed $event, InlinePush $push, callable $dispatch): void
    {
        if ($events::class !== Dispatcher::class
            || ($events->getRawListeners()[JobPushed::class][0] ?? null) !== StoreMonitoredTags::class) {
            $dispatch();

            return;
        }

        self::$pending ??= new WeakMap;
        self::$pending[$event] = $push;
        try {
            $dispatch();
        } finally {
            // Deferred delivery must read the monitoring set when it actually runs.
            unset(self::$pending[$event]);
        }
    }

    public function handle(JobPushed $event)
    {
        $push = self::$pending[$event] ?? null;
        if ($push !== null) {
            unset(self::$pending[$event]);
            // A custom wrapper can change monitoring before calling the listener.
            if ($this->tags instanceof HorizonTags
                && (debug_backtrace(DEBUG_BACKTRACE_IGNORE_ARGS, 2)[1]['class'] ?? null) === Dispatcher::class
                && ($matches = $push->monitored($this->tags->redis->connection('horizon'), $event->payload)) !== null) {
                if ($matches) {
                    $this->tags->add($event->payload->id(), $matches);
                }

                return;
            }
        }

        parent::handle($event);
    }
}
