<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Container\Container;
use Illuminate\Events\Dispatcher;
use Laravel\Horizon\Contracts\JobRepository;
use Laravel\Horizon\Events\JobsMigrated;
use Laravel\Horizon\JobPayload;
use Laravel\Horizon\Listeners\MarkJobsAsMigrated;
use ReflectionClass;
use ReflectionProperty;
use WeakMap;

/** @internal Keep a validated wire frame until Horizon needs the full payload. */
final class MigrationPayload
{
    /** @var WeakMap<DashboardPayload, array{string, int, string}>|null */
    private static ?WeakMap $fields = null;

    public static function eligible(Container $app): bool
    {
        if (PHP_VERSION_ID < 80400 || config('id-queue.dashboard') !== true) {
            return false;
        }

        $events = $app['events'];
        if ($events::class !== Dispatcher::class || $app->bound(MarkJobsAsMigrated::class)
            || ! method_exists($events, 'getRawListeners')
            || ($events->getRawListeners()[JobsMigrated::class] ?? []) !== [MarkJobsAsMigrated::class]
            || count($events->getListeners(JobsMigrated::class)) !== 1) {
            return false;
        }

        // A deferred event can be replayed under a different application
        // key. Container::extend can also wrap a listener without binding it.
        // If the framework changes these checks, keep the ordinary snapshot.
        static $supported, $deferring, $extenders;
        if (! isset($supported)) {
            $file = (new ReflectionClass(MarkJobsAsMigrated::class))->getFileName();
            $supported = property_exists(Dispatcher::class, 'deferringEvents')
                && property_exists(Container::class, 'extenders') && $file && is_readable($file)
                && hash_file('sha256', $file) === '96ad1ea320ff76d565d96c9a4b129af90d166c130e2e57848ca5435ab1f2085e';
        }
        if (! $supported) {
            return false;
        }
        $deferring ??= new ReflectionProperty(Dispatcher::class, 'deferringEvents');
        $extenders ??= new ReflectionProperty(Container::class, 'extenders');
        $wrappers = $extenders->getValue($app);

        return $deferring->getValue($events) === false && is_array($wrappers)
            && ! isset($wrappers[MarkJobsAsMigrated::class]) && ! isset($wrappers[JobRepository::class])
            && $app->isShared(JobRepository::class) && $app->make(JobRepository::class) instanceof DashboardRepository;
    }

    public static function capture(Codec $codec, #[\SensitiveParameter] string $body, int $attempts,
        string $connection, string $queue, ?array &$eager): ?DashboardPayload
    {
        $fields = $codec->migrationFields($body, $attempts, $eager);
        if ($fields === null) {
            return null;
        }

        // A missing dashboard row calls the normal restoration path. Reading
        // any property also materializes the original event for a decorator.
        static $type;
        $type ??= new ReflectionClass(DashboardPayload::class);
        $payload = $type->newLazyGhost(static function (DashboardPayload $target) use (
            $codec, $body, $attempts, $connection, $queue
        ): void {
            unset(self::$fields[$target]);
            $job = new JobPayload('{}');
            $job->decoded = $codec->decode($body);
            $job->decoded['attempts'] = $attempts;
            $job->value = EventJson::encode($job->decoded);
            $target->__construct($job, $connection, $queue);
        });
        self::$fields ??= new WeakMap;
        self::$fields[$payload] = $fields;

        return $payload;
    }

    public static function fields(JobPayload $payload): ?array
    {
        return self::$fields[$payload] ?? null;
    }
}
