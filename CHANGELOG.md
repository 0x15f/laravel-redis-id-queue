# Changelog

## [0.4.0](https://github.com/0x15f/laravel-redis-id-queue/compare/v0.3.0...v0.4.0) (2026-12-26)


### Features

* omit duplicate Laravel job fields with opt-in IQ5 frames ([9f79102](https://github.com/0x15f/laravel-redis-id-queue/commit/9f7910202df2f8d644430035534b273ed5a87af8))
* pack Laravel encrypted commands for Redis and Horizon ([7ac7e03](https://github.com/0x15f/laravel-redis-id-queue/commit/7ac7e035d31209cd265cd449db182169d6234da6))


### Performance Improvements

* acknowledge eligible Horizon leases with dashboard completion ([bb40a01](https://github.com/0x15f/laravel-redis-id-queue/commit/bb40a01949faaf2f0eb7a2641fe2dd9355c1f421))
* allow compact Horizon history to omit unused timestamps ([1be184a](https://github.com/0x15f/laravel-redis-id-queue/commit/1be184a66ef676005b65cd0d5080c2b663c2241b))
* avoid rebuilding full Base64 commands during packing and event encoding ([fca09af](https://github.com/0x15f/laravel-redis-id-queue/commit/fca09af658ff80937db00da5ae81873c94af8a3d))
* batch delayed and expired Redis queue moves and trim Horizon updates ([1cdf5da](https://github.com/0x15f/laravel-redis-id-queue/commit/1cdf5da41d8d28f3bee0a38f07ee310a14982963))
* check bounded Horizon tag membership during inline push ([caad0a5](https://github.com/0x15f/laravel-redis-id-queue/commit/caad0a53f65428e63fb1ed5655e615ddc304624c))
* check for an empty Horizon monitoring set during inline push ([f29af42](https://github.com/0x15f/laravel-redis-id-queue/commit/f29af4240403015a9341149847d62d3542e3242c))
* check Horizon tags in the completion script ([a6a2c0f](https://github.com/0x15f/laravel-redis-id-queue/commit/a6a2c0fbe5fd6892b4241e3cfad5725742d4a1ce))
* compact Laravel and Horizon metadata with opt-in IQ4 frames ([16a2eb3](https://github.com/0x15f/laravel-redis-id-queue/commit/16a2eb3acf328780aada7f85e62be3dfda7c11da))
* defer Laravel dispatch payloads for large jobs on opt-in connections ([9d7dfd7](https://github.com/0x15f/laravel-redis-id-queue/commit/9d7dfd7c23516938d52a972da965b4929ec73cc1))
* defer large Horizon event JSON on PHP 8.4 and bound IQ3 buffers ([7f55613](https://github.com/0x15f/laravel-redis-id-queue/commit/7f556133afae37bc72a814f25ae07dcb108e5ad5))
* defer large Horizon migration payloads for the stock listener ([2640032](https://github.com/0x15f/laravel-redis-id-queue/commit/26400325002719c1b0273b559d2e54335752f9ae))
* defer Redis attempt counters until first reservation when opted in ([9d94d09](https://github.com/0x15f/laravel-redis-id-queue/commit/9d94d09dde467bc3510c18eb1b420922c1304a3f))
* optionally publish Horizon and queue records with one frame ([70f8323](https://github.com/0x15f/laravel-redis-id-queue/commit/70f8323f42d25787b9188a215c10a0b39b85d43e))
* optionally record Horizon metrics during completion ([d1b16b9](https://github.com/0x15f/laravel-redis-id-queue/commit/d1b16b9ba55273401579edb66caff2459a3d63e2))
* optionally reuse migrated Horizon frames across reservations ([dea1bb6](https://github.com/0x15f/laravel-redis-id-queue/commit/dea1bb606cbccbf4fb9f4d4216d129ae9a85a9d7))
* probe repeatedly idle Redis queues before allocating a reservation ([e30e589](https://github.com/0x15f/laravel-redis-id-queue/commit/e30e58908f3b83dec5bd90fd99625201dcb11de6))
* reduce JSON encoding work for large Laravel and Horizon dispatches ([4eb23af](https://github.com/0x15f/laravel-redis-id-queue/commit/4eb23af863cbf5d07f68858db9dcab9d14190e00))
* reduce migration traffic, tag lookup cost and queue inspection memory ([f5ed756](https://github.com/0x15f/laravel-redis-id-queue/commit/f5ed756a889f8942de4c849e660de04aec79442a))
* reduce queue polling, payload copies and Horizon overhead ([100d9cc](https://github.com/0x15f/laravel-redis-id-queue/commit/100d9cc44c7f246737e92082bfd950ac200ffa61))
* reuse Horizon IDs in Redis scripts and speed up large command JSON ([372a675](https://github.com/0x15f/laravel-redis-id-queue/commit/372a67563ccce39d6cfed5fd535a27d6392dcd07))
* reuse Laravel payload arrays when dispatching small jobs ([17b6f1c](https://github.com/0x15f/laravel-redis-id-queue/commit/17b6f1c04963d8aca696d16b4eb2ef1d11cdbf36))
* reuse pending JSON and trim redundant Redis writes ([c5ff423](https://github.com/0x15f/laravel-redis-id-queue/commit/c5ff42304d591c627514f5071dd10b5fb8209dbd))
* reuse validated Horizon migration payloads and release decode buffers earlier ([497c9e1](https://github.com/0x15f/laravel-redis-id-queue/commit/497c9e1ab240d7c9b19203bba5c8070497c988e9))
* send one frame when scheduling delayed Horizon jobs with inline push ([d948c42](https://github.com/0x15f/laravel-redis-id-queue/commit/d948c42932d499478063b983d39eb86004748d6b))
* skip absent Laravel queue attributes on annotated jobs ([c7cb000](https://github.com/0x15f/laravel-redis-id-queue/commit/c7cb000cfd02c60bcb83ed91442c2014d19422be))
* skip empty migration checks and allow polling without Redis wake-ups ([ef62427](https://github.com/0x15f/laravel-redis-id-queue/commit/ef6242721e8a472fd5b82a00fc9ecc33a07a0134))
* skip repeated Laravel attribute searches for plain jobs ([89174d1](https://github.com/0x15f/laravel-redis-id-queue/commit/89174d1901400128e6d4d8c8a826db5ebcc2f724))
* stage Horizon payloads and reuse pending frames on standalone Redis ([5587050](https://github.com/0x15f/laravel-redis-id-queue/commit/5587050ca56846f23dc33e8f774f77674d96b25d))


### Miscellaneous Chores

* prepare the 0.4.0 release ([f4141b3](https://github.com/0x15f/laravel-redis-id-queue/commit/f4141b3e4972046012c360d2d9c08d443a9ef8d8))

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
