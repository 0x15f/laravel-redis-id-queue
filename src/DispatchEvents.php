<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Queue\Events\JobQueued;
use Illuminate\Queue\Events\JobQueueing;
use ReflectionClass;

/** @internal Defer only the raw string on Laravel's producer events. */
final class DispatchEvents
{
    // Both supported implementations simply promote the constructor arguments.
    // Fall back to normal dispatch if an upgrade changes either implementation.
    private const IMPLEMENTATIONS = [
        JobQueueing::class => [
            '9d7ca7244b64280d53368708912e1cbdbbe0c65c4c7d6bc598d4523d5971415f',
            '5384243b994b564711861688d1aa9129e71bb08d3fb14c4287c3142faaa86110',
        ],
        JobQueued::class => [
            'ac6a77dfb67110efd5f811074c2ce590a0c1da483d59824a0f233c5975ed75dc',
            '2042d9814730e7ca52701861df3cd2e188c38a3e416d83c9e44f52667afdae77',
        ],
    ];

    public static function supported(): bool
    {
        static $supported;
        if (isset($supported)) {
            return $supported;
        }

        if (PHP_VERSION_ID < 80400 || ! function_exists('hash_file')) {
            return $supported = false;
        }

        foreach (self::IMPLEMENTATIONS as $class => $digests) {
            $file = (new ReflectionClass($class))->getFileName();
            if (! $file || ! is_readable($file) || ! in_array(hash_file('sha256', $file), $digests, true)) {
                return $supported = false;
            }
        }

        return $supported = true;
    }

    public static function make(JobQueueing|JobQueued $event, EventJson $snapshot): JobQueueing|JobQueued
    {
        $type = new ReflectionClass($event);
        $properties = get_object_vars($event);
        unset($properties['payload']);
        $type->resetAsLazyGhost($event, static function (JobQueueing|JobQueued $event) use ($snapshot): void {
            $event->payload = $snapshot->value();
        });
        foreach ($properties as $key => $value) {
            $type->getProperty($key)->setRawValueWithoutLazyInitialization($event, $value);
        }

        return $event;
    }
}
