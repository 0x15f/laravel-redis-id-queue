<?php

declare(strict_types=1);

namespace IdQueue;

use Illuminate\Contracts\Config\Repository;
use Illuminate\Queue\QueueManager;
use InvalidArgumentException;
use LogicException;

/** Configure existing Redis queue connections before any producers or workers resolve them. */
final class Rollout
{
    public static function apply(Repository $config, QueueManager $queues, bool $horizon): void
    {
        $options = $config->get('id-queue', []);
        $mode = $options['mode'] ?? 'off';
        if (! in_array($mode, ['off', 'legacy', 'id', 'only'], true)) {
            throw new InvalidArgumentException('ID_QUEUE_MODE must be off, legacy, id or only.');
        }

        $dashboard = $options['dashboard'] ?? 'auto';
        if ($dashboard === 'auto') {
            $dashboard = match ($mode) {
                'legacy' => 'read',
                'id', 'only' => true,
                default => false,
            };
        }
        $config->set('id-queue.dashboard', $dashboard);
        if ($mode === 'off') {
            return;
        }

        $connections = $config->get('queue.connections', []);
        $selection = $options['connections'] ?? '*';
        if (is_string($selection)) {
            $selection = array_map('trim', explode(',', $selection));
        }
        if (! is_array($selection) || $selection === []) {
            throw new InvalidArgumentException('Select Redis queue connection names or * in ID_QUEUE_CONNECTIONS.');
        }
        if ($selection === ['*']) {
            $selection = array_keys(array_filter($connections, static fn ($entry) =>
                in_array($entry['driver'] ?? null, ['redis', 'redis-id', 'horizon-id'], true)
            ));
        }

        foreach ($selection as $name) {
            $entry = $connections[$name] ?? [];
            if (! in_array($entry['driver'] ?? null, ['redis', 'redis-id', 'horizon-id'], true)) {
                throw new InvalidArgumentException("[$name] is not a Redis queue connection.");
            }
            if ($queues->connected($name)) {
                throw new LogicException("Redis queue [$name] was resolved before ID Queue booted. Resolve it after providers boot.");
            }

            if ($entry['driver'] === 'redis' && ! array_key_exists('retry_after', $entry)) {
                $entry['retry_after'] = 60;
            }
            $driver = $entry['driver'] === 'redis' ? ($horizon ? 'horizon-id' : 'redis-id') : $entry['driver'];
            $entry['driver'] = $driver;
            $entry['migration'] = $mode === 'only' ? 'off' : $mode;
            // Blocking a single list would starve the other format. Zero also stalls delayed jobs.
            if ($mode !== 'only' || (int) ($entry['block_for'] ?? 0) === 0) {
                $entry['block_for'] = null;
            }
            if ((int) ($entry['migration_batch_size'] ?? -1) === -1) {
                $entry['migration_batch_size'] = 100;
            }
            foreach (['codec', 'threshold', 'compress_encrypted', 'exclude_encrypted', 'mirror_bodies'] as $key) {
                $entry[$key] ??= $options[$key];
            }
            $entry['required_codecs'] = array_values(array_unique([
                ...($entry['required_codecs'] ?? []), $entry['codec'],
            ]));
            $entry['lazy_events'] ??= $options['lazy_events'] ?? false;
            $entry['lazy_migrations'] ??= $options['lazy_migrations'] ?? false;
            $entry['lazy_dispatch'] ??= $options['lazy_dispatch'] ?? false;
            $entry['migration_window'] ??= $options['migration_window'] ?? false;
            $entry['sparse_attempts'] ??= $options['sparse_attempts'] ?? false;
            $entry['notify'] ??= $options['notify'] ?? true;
            $entry['idle_probe'] ??= $options['idle_probe'] ?? false;
            $entry['pack_encrypted'] ??= $options['pack_encrypted'] ?? false;
            $entry['compact_metadata'] ??= $options['compact_metadata'] ?? false;
            $entry['compact_defaults'] ??= $options['compact_defaults'] ?? false;
            // No new completion receipts when returning to JSON. Replay outstanding entries first.
            $entry['dashboard_receipts'] = $driver === 'horizon-id' && $dashboard === true
                && ($entry['dashboard_receipts'] ?? $options['dashboard_receipts']);
            $connections[$name] = $entry;
        }

        $config->set('queue.connections', $connections);
    }
}
