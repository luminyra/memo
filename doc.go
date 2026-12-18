// Package memo is an in-memory cache for Go 1.27 with pluggable eviction
// policies, TTL with jitter, batch loaders, missing-key caching and
// stale-while-revalidate.
//
// # Configuration
//
// A [Cache] is configured with a plain [Config] struct, where only Capacity
// is required, or MaxCost with a Weigher, and created with [New]:
//
//	users, err := memo.New(memo.Config[int, User]{
//		Capacity: 10_000,
//		TTL:      time.Minute,
//		Loader:   loadUsers, // func(ctx context.Context, ids []int) (map[int]User, error)
//	})
//
// # Loading
//
// A [Loader] takes a batch of keys. [Cache.Get] loads a single key, while
// [Cache.GetMany] loads all of its misses with one Loader call, so a
// database-backed Loader can run a single IN query. Concurrent loads of the
// same key are coalesced into one call. With Config.CacheMissing, keys the
// Loader does not return are remembered until their TTL expires; with
// Config.StaleWhileRevalidate, an expired value is served while it is
// reloaded in the background. Config.MaxConcurrentLoads caps the number of
// Loader calls running at once; a Loader that reads its own cache with the
// context it received is not held back by that cap. Every load finishes its waiters however the
// Loader ends: a panic reaches the waiting callers as a [conc.Panic].
// Config.LoadTimeout bounds each Loader call, [Cache.Close] cancels them, and
// a write or deletion during a load keeps its result from being stored.
//
// # Behavior
//
// A Cache is bounded by its number of entries, Config.Capacity, by their
// total cost, Config.MaxCost as reported by Config.Weigher, such as bytes,
// or both; every eviction policy applies to either bound. An entry costing
// more than the bound is not cached.
//
// A Cache is safe for concurrent use. Config.Shards splits it into
// independently locked parts for heavily concurrent workloads, and writes
// reuse memory instead of allocating. [Cache.All] iterates over the fresh
// entries one shard at a time, seeing each shard as it was when iteration
// reached it. Expired entries are removed lazily on access or when
// evicted, so [Cache.Len] may count entries that have expired but have not
// been removed yet. Time-dependent behavior uses the [time] package directly,
// so tests can control it with [testing/synctest]. [Cache.Stats] counts
// hits, misses, loads, evictions and expirations for metrics.
//
// # Distributed caching
//
// [Config.Distributed] shares a cache with other processes: a [Remote]
// second level read before the Loader, a [Broadcaster] that carries
// [Cache.Invalidate] to the other replicas, or both. Its settings are
// grouped in [DistributedConfig]; a nil Distributed keeps the cache local.
//
// The package is inspired by samber/hot and the HTTP stale-while-revalidate
// cache directive.
package memo
