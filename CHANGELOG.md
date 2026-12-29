# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.5, nats 0.3.2, redis 0.3.2] - 2026-12-29

Released as `v0.9.5`, `nats/v0.3.2`, `redis/v0.3.2`.

### Dependencies

- [`memo`](https://github.com/luminyra/memo/compare/v0.9.4...v0.9.5) updates its Go module dependencies, including `conc v0.6.0`.
- [`nats`](https://github.com/luminyra/memo/compare/nats/v0.3.1...nats/v0.3.2) updates its Go module dependencies, including `conc v0.6.0`, `memo v0.9.4`.
- [`redis`](https://github.com/luminyra/memo/compare/redis/v0.3.1...redis/v0.3.2) updates its Go module dependencies, including `memo v0.9.4`.

## [0.9.4] - 2026-12-28

Released as `v0.9.4`.

### Fixed

- A `Loader` may sort or modify its key slice without mixing up values for batch callers, callers waiting on the same load, or the shared cache.
- `Get` and `GetMany` serve stale entries within the configured grace period without starting a background reload if the request context has already ended.
- Cache methods panic on keys that cannot compare equal to themselves, including NaN, before taking locks or changing any entry in a batch. Such keys could previously leave a load pending or break eviction.

## [0.9.3] - 2026-12-27

Released as `v0.9.3`.

### Documentation

- `StaleWhileRevalidate`: a loader that fails at once is called again by nearly every `Get` of an expired key. The README and the field's comment say so and show how to put a circuit breaker around the loader.

## [0.9.2, nats 0.3.1, redis 0.3.1] - 2026-12-20

Released as `v0.9.2`, `nats/v0.3.1`, `redis/v0.3.1`.

### Fixed

- A `Weigher` panic while weighing loaded values no longer ends the program from the loading goroutine. It fails the load like a `Loader` panic: waiters re-panic with a `conc.Panic`, and a background reload reports it to `OnLoadError` or `slog`.
- A panic in `Config.OnLoadError` or `DistributedConfig.OnError` is logged with `slog` instead of crashing the loading or background goroutine.
- `Invalidate` returns every key that the `Codec` could not encode, joined with `errors.Join`, instead of only the last one.

### redis

- `Remote.Get` no longer drops the valid hits of a batch when deleting its corrupt entries fails; the cleanup is best effort and retried on the next read.
- Add doc comments to the exported API.

### nats

- Add doc comments to the exported API and fix a key-encoding test that compared a value with itself.

## [0.9.1, nats 0.3.0, redis 0.3.0] - 2026-12-18

Released as `v0.9.1`, `nats/v0.3.0`, `redis/v0.3.0`.

### Changed

- A panic in a `Remote`, `Broadcaster` or `Codec` function is now reported as a `*conc.Panic` from `github.com/luminyra/conc` v0.5.0, which keeps the panic value and stack and unwraps a panicked error. Its text changes from `memo: adapter panic: <value>` to `conc: task panicked: <value>` followed by the stack. `DistributedConfig.OnError` receives it as is, and the errors returned by `New`, `Invalidate` and `Close` wrap it, as in `memo: delete: conc: task panicked: ...`. Use `errors.AsType[*conc.Panic]` to recognize it.
- A `Remote` call or `Broadcaster.Publish` that calls `runtime.Goexit` now fails at once with `conc.ErrGoexit` instead of after `DistributedConfig.Timeout`.

### nats, redis

- Require memo v0.9.0 and configure shared caches with `Config.Distributed: &memo.DistributedConfig[K, V]{...}` in the README examples and integration tests; `RemoteTimeout` is now `DistributedConfig.Timeout` and `OnRemoteError` is `DistributedConfig.OnError`.

## [0.9.0] - 2026-12-18

Released as `v0.9.0`.

### Changed

- **Breaking:** the settings for sharing a cache between processes moved from `Config` into `Config.Distributed`, a `*DistributedConfig[K, V]`; nil keeps the cache local. Local cache and loader settings stay in `Config`. Migrate `Codec`, `Remote`, `RemoteTTL`, `Broadcaster` and `InvalidateRedelay` to the same names in `DistributedConfig`, `RemoteTimeout` to `DistributedConfig.Timeout` and `OnRemoteError` to `DistributedConfig.OnError`. A `DistributedConfig` with neither `Remote` nor `Broadcaster` is rejected by `New`. `New` copies it, so later changes to the caller's struct do not reach the cache.
- `Cache.All` no longer copies the whole cache before the loop starts. It copies one shard at a time under that shard's lock when iteration reaches it and yields with no lock held, so memory grows with the largest shard instead of the whole cache. Each shard is seen as it was when iteration reached it, not all shards at one moment; with one shard the result is a snapshot as before. Entries are read when ranging, not when `All` is called.

## [0.8.0] - 2026-12-18

Released as `v0.8.0`.

- A Loader panic that no caller waits for, such as one in a `StaleWhileRevalidate` background reload, is now logged with `slog` when `OnLoadError` is unset instead of ending the program.

## [nats 0.2.1, redis 0.2.1] - 2026-12-15

Released as `nats/v0.2.1`, `redis/v0.2.1`.

- Require memo v0.7.0 so shared caches get delayed invalidation by default. Verify both notifications against real NATS and Redis servers.

## [0.7.0] - 2026-12-15

Released as `v0.7.0`.

- With `Remote`, `Invalidate` now schedules a second delete by default and repeats the notification when configured. Zero `InvalidateRedelay` uses twice `RemoteTimeout` (200 ms by default). Set a positive delay to override it or a negative value to disable it. Local and broadcast-only caches are unchanged.

## [nats 0.2.0, redis 0.2.0] - 2026-12-15

Released as `nats/v0.2.0`, `redis/v0.2.0`.

- Reject non-UTF-8 broadcasts and purge on detected gaps. Redis isolates malformed values. NATS requires History 1, validates fallback MaxAge and expires purge markers where supported.

## [0.6.0] - 2026-12-15

Released as `v0.6.0`.

- Index resident and loading keys, expose per-operation error counters and add optional delayed invalidation. The second delete is disabled by default. Set InvalidateRedelay to twice RemoteTimeout to enable it.

- Index resident and loading keys for invalidation, cap freshness at the remaining remote TTL, isolate adapter failures and count errors by operation. Enable InvalidateRedelay at twice RemoteTimeout to repeat deletes after late writes. It defaults to zero (disabled).

- Age LFU frequencies so yesterday’s hot keys can be evicted. Background reloads now use a non-nil context.

## [nats 0.1.1] - 2026-12-15

- Preserve lazy startup with RetryOnFailedConnect. Queue subscriptions during reconnect.

## [nats 0.1.0, redis 0.1.0] - 2026-12-15

- Add JetStream KV and Redis shared stores, Core NATS and Redis Pub/Sub invalidation and Docker integration suites.

## [0.5.0] - 2026-12-15

- Add optional shared read-through caching, peer invalidation, distributed counters and in-memory test adapters. Close reports subscription shutdown errors when broadcasting is enabled.
- Config and Stats have new fields. Use keyed literals when upgrading.

## [0.4.0] - 2026-12-15

Released as `v0.4.0`.

### Added

- `Cache.Stats` returns hits, misses, Loader calls by outcome with their total time, evictions and expirations, for metrics such as a hit ratio. Counting adds no allocation; a hit stays at 0 allocations.

## [0.3.0] - 2026-12-14

Released as `v0.3.0`.

### Added

- `Config.MaxCost` and `Config.Weigher` bound a cache by the total cost of its entries, such as their size in bytes, with any eviction policy and with `Shards`, which split `MaxCost` like `Capacity`. A write evicts entries in policy order until the new entry fits; an entry costing more than the bound, or its shard's part of it, is not cached. Reads never call the `Weigher`, so a hit stays at 0 allocations.
- `Cache.Cost` returns the total cost of the stored entries.

### Changed

- `Capacity` may be zero when `MaxCost` is set, meaning no limit on the number of entries.

## [0.2.0] - 2026-12-14

Released as `v0.2.0`.

### Added

- `Config.LoadTimeout` bounds each Loader call, so a stuck data source cannot hold a key's load, or a `MaxConcurrentLoads` slot, forever.
- `Cache.Close` cancels running Loader calls with the cause `ErrClosed` and makes later loads fail with `ErrClosed` without calling the Loader. Stored entries stay readable and writable.
- `Config.OnLoadError` reports every failed load, including background reloads that no caller waits for. With it set, a Loader panic during such a reload is reported instead of ending the program.

### Changed

- **Behavior change:** `SetWithTTL` with a negative TTL treats the value as already expired: it stores nothing and removes the key. Before, a negative TTL stored the value forever, so `SetWithTTL(k, v, time.Until(expiry))` with a past expiry never expired.
- `GetMany` reloads the expired keys it serves under `StaleWhileRevalidate` with a single Loader call, together with its misses, instead of one Loader call per key.
- `New` and `Purge` no longer reserve index space for the whole `Capacity` up front, so a large `Capacity` set as a safety limit costs memory only as entries arrive; `Purge` keeps the memory already in use for reuse.

### Fixed

- `Set`, `SetWithTTL`, `Delete` and `Purge` during a running load of the same key no longer let the load store its older result when it finishes. The callers waiting for the load still receive it, and a later miss starts a fresh load.
- A huge TTL, such as `time.Duration(math.MaxInt64)`, no longer overflows into an entry that has already expired; it never expires.
- The LFU use count saturates instead of wrapping around after 2³² hits, which made the hottest key the next to be evicted.

## [0.1.1] - 2026-12-09

### Changed

- Use coll and fp internally for batch error deduplication and optional results. The public API is unchanged.

## [0.1.0] - 2026-12-01

### Added

- In-memory cache with LRU, LFU and FIFO eviction, TTL with jitter, batch loaders, `GetMany`, missing-key caching and stale-while-revalidate.
- `Config.MaxConcurrentLoads` caps the number of loader calls running at once. Loads that a loader starts or joins on its own cache, with the context it received, skip the cap, so a loader can read its own cache without deadlocking.
- Every load finishes its waiters however the loader ends: a loader that calls `runtime.Goexit` fails the load with `conc.ErrGoexit`, and a loader panic re-panics in the waiting callers as a `conc.Panic`, or in the loading goroutine if nobody waits.
- A miss whose context has already ended returns `context.Cause(ctx)` without starting a load, and a caller that stops waiting gets `context.Cause(ctx)`.
- Depends on `github.com/luminyra/conc`.
- `Config.Shards` splits a cache into independently locked parts for concurrent workloads.
- Entries live in one slice linked by index: writes and evictions do not allocate, and a cache hit takes 16 ns.
- Benchmarks (`make bench`).
- A Makefile with the development tasks (`make help`).
- Requires Go 1.27 or later.
