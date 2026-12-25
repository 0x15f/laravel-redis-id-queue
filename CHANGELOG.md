# Changelog

## [0.3.0](https://github.com/0x15f/laravel-redis-id-queue/compare/v0.2.0...v0.3.0) (2026-12-25)


### Features

* compress unchanged encrypted jobs and roll out across Laravel Redis queues ([c6dd1d2](https://github.com/0x15f/laravel-redis-id-queue/commit/c6dd1d2fddcc0cadee2f11e3d97cb3141c707972))


### Bug Fixes

* recover Predis slot discovery when a cluster seed refuses connections ([aa8e960](https://github.com/0x15f/laravel-redis-id-queue/commit/aa8e960bef56d606010a224da943359766674cde))

## [0.2.0](https://github.com/0x15f/laravel-redis-id-queue/compare/v0.1.0...v0.2.0) (2026-12-25)


### Features

* support Redis Cluster, rolling JSON migrations and job recovery ([d45c025](https://github.com/0x15f/laravel-redis-id-queue/commit/d45c025b6334a63094823d078e1eb5a2ed5e7e35))

## 0.1.0

- Introduce Redis ID queues with FIFO delivery, lease tokens, delayed jobs and retries.
- Support Zstd level 3, LZ4 and uncompressed binary frames.
- Add optional compact Horizon storage and a staged dual-reader rollout.
- Include integration tests, benchmark data and an offline traffic calculator.
