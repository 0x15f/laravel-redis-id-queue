<?php

return [
    // off leaves existing connections alone. legacy and id read both formats.
    'mode' => env('ID_QUEUE_MODE', 'off'),
    'connections' => env('ID_QUEUE_CONNECTIONS', '*'),
    'codec' => env('ID_QUEUE_CODEC', 'zstd'),
    'threshold' => env('ID_QUEUE_THRESHOLD', 1024),
    'compress_encrypted' => env('ID_QUEUE_COMPRESS_ENCRYPTED', false),
    'pack_encrypted' => env('ID_QUEUE_PACK_ENCRYPTED', false),
    // Upgrade all queue and Horizon readers before writing IQ4 frames.
    'compact_metadata' => env('ID_QUEUE_COMPACT_METADATA', false),
    // Enable only after every reader reports support for IQ5.
    'compact_defaults' => env('ID_QUEUE_COMPACT_DEFAULTS', false),
    'exclude_encrypted' => [],
    'lazy_events' => env('ID_QUEUE_LAZY_EVENTS', false),
    // Keep large migration payloads encoded for Horizon's stock listener on PHP 8.4+.
    'lazy_migrations' => env('ID_QUEUE_LAZY_MIGRATIONS', false),
    // Defer the Laravel JobQueueing and JobQueued payload on PHP 8.4+.
    'lazy_dispatch' => env('ID_QUEUE_LAZY_DISPATCH', false),
    // Keep up to 1 MiB of encoded delayed jobs for subsequent Horizon polls.
    'migration_window' => env('ID_QUEUE_MIGRATION_WINDOW', false),
    'reuse_pending' => env('ID_QUEUE_REUSE_PENDING', false),
    // Send one frame for eligible immediate or delayed Horizon and queue writes.
    'inline_push' => env('ID_QUEUE_INLINE_PUSH', false),
    'mirror_bodies' => env('ID_QUEUE_MIRROR_BODIES', false),
    'sparse_attempts' => env('ID_QUEUE_SPARSE_ATTEMPTS', false),
    'notify' => env('ID_QUEUE_NOTIFY', true),
    // Check empty queues with a smaller request after two empty polls.
    'idle_probe' => env('ID_QUEUE_IDLE_PROBE', false),
    'dashboard_receipts' => env('ID_QUEUE_DASHBOARD_RECEIPTS', false),
    'dashboard_timestamps' => env('ID_QUEUE_DASHBOARD_TIMESTAMPS', true),
    // Sample successful jobs before the completion write and send metrics with it.
    'inline_metrics' => env('ID_QUEUE_INLINE_METRICS', false),
    // Acknowledge eligible standalone leases and finish Horizon history together.
    'inline_ack' => env('ID_QUEUE_INLINE_ACK', false),

    // Auto selects dual readers before compact writes. Manual drivers default to stock Horizon.
    'dashboard' => env('ID_QUEUE_DASHBOARD', 'auto'),
];
