<img align="right" src="https://images.luminyra.dev/luminyra/github/memo/logo-v5.webp" alt="An open wooden drawer with a coral index card at the front." width="96" height="96">

# memo

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/memo.svg)](https://pkg.go.dev/github.com/luminyra/memo)
[![CI](https://github.com/luminyra/memo/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/memo/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/memo)](https://goreportcard.com/report/github.com/luminyra/memo)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

memo keeps the results of slow lookups in memory, so your program asks the database, an API or the disk once instead of on every request.

You give it a function that loads values, and memo takes care of the rest: it remembers results, expires them after a while, evicts old entries when it is full, and makes sure that a hundred concurrent requests for the same key trigger only one load.

- **Read-through loading.** `Get` calls your loader on a miss; `GetMany` loads all missing keys with one call, so a page of 50 customers costs one query.
- **No thundering herd.** Concurrent misses for the same key share a single load.
- **Freshness controls.** TTL with jitter, caching of "not found" answers, and stale-while-revalidate.
- **LRU, LFU or FIFO eviction**, chosen with one config field, by entry count, by total cost such as bytes, or both.
- **Plain configuration.** A validated `Config` struct; only `Capacity`, or `MaxCost` with a `Weigher`, is required.
- **Fast.** A cache hit takes 16 ns, writes do not allocate, and `Shards` spreads concurrent load over several locks.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/memo/cover.webp" alt="A golden key rests in an olive cache slot connected to request tags." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [How it works](#how-it-works) · [Performance](#performance) · [API at a glance](#api-at-a-glance)

## When to use it

memo is a good fit when the same values are read far more often than they change, for example:

- customer profiles, permissions or feature flags looked up on every request,
- configuration or exchange rates fetched from another service,
- expensive computations whose results can be reused for a few minutes.

Each instance keeps its own local copy and can optionally [share values and invalidate peers](#distributed-caching).

## Install

```sh
go get github.com/luminyra/memo
```

memo requires Go 1.27 or later. It uses the Go standard library and the Luminyra foundation libraries coll, conc and fp.

## Getting started

The program below caches customers that would normally come from a database. Copy it into `main.go` and run it with `go run .`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/memo"
)

type Customer struct {
	ID   int
	Name string
}

// loadCustomers stands in for a query such as
// SELECT id, name FROM customers WHERE id IN (...).
func loadCustomers(_ context.Context, ids []int) (map[int]Customer, error) {
	fmt.Println("query database:", ids)
	names := map[int]string{1: "alice", 2: "bob", 3: "carol"}
	customers := make(map[int]Customer, len(ids))
	for _, id := range ids {
		if name, ok := names[id]; ok {
			customers[id] = Customer{ID: id, Name: name}
		}
	}
	return customers, nil
}

func main() {
	customers, err := memo.New(memo.Config[int, Customer]{
		Capacity: 10_000,          // keep at most 10,000 customers in memory
		TTL:      5 * time.Minute, // reload a customer after five minutes
		Loader:   loadCustomers,   // called on a cache miss
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()
	for range 3 {
		customer, found, err := customers.Get(ctx, 1)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(customer.Name, found)
	}
}
```

The database is queried once; the next two calls are answered from memory:

```text
query database: [1]
alice true
alice true
alice true
```

Three things to notice:

1. **The loader takes its own copy of the key slice** and returns a map. It may sort the slice in place. A key missing from the map means "this customer does not exist", and `Get` then reports `found == false`.
2. **`Get` returns `(value, found, err)`.** `err` is the loader's error, or the context's error if you stop waiting.
3. **Only `Capacity` is required**, or `MaxCost` with a `Weigher` for a cache bounded by size. Every other `Config` field is optional, and its zero value turns the feature off. `New` checks the whole configuration and returns an error if something does not make sense.

Keys must compare equal to themselves. A NaN or an interface holding a slice causes a panic before the cache changes any entry, even in a batch.

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/memo/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/memo/demo.webp" alt="Ten goroutines read the same uncached key. One loader call provides the result, which later reads can retrieve from memory." width="760"></a>
</p>

## Common tasks

### Load many keys with one query

`GetMany` returns the cached values immediately and loads all the missing keys with **a single** loader call, so a page that shows 50 customers costs at most one database round trip:

```go
found, err := customers.GetMany(ctx, []int{1, 2, 3, 404})
// found has an entry for every customer that exists; 404 is simply absent.
```

### Stop asking for keys that do not exist

Without help, a request for a customer that does not exist reaches the database every time. `CacheMissing` remembers "not found" answers until their TTL expires:

```go
memo.Config[int, Customer]{Capacity: 10_000, TTL: time.Minute, Loader: loadCustomers, CacheMissing: true}
```

### Keep serving while data refreshes

With `StaleWhileRevalidate`, an expired value is still returned for a grace period while memo reloads it in the background, so readers never wait for the database once a value has been cached:

```go
memo.Config[int, Customer]{Capacity: 10_000, TTL: time.Minute, Loader: loadCustomers, StaleWhileRevalidate: 30 * time.Second}
```

A failed reload leaves the value expired, so the next `Get` starts another one. Only one reload of a key runs at a time, but a database that is down often fails at once, and then nearly every `Get` of an expired key calls the loader. Put a circuit breaker around the loader, such as the one of [resil](https://github.com/luminyra/resil), to spare the database: readers keep the stale value for the grace period, and the loader goes through again after the breaker's cooldown.

```go
breaker, err := resil.NewBreaker(resil.BreakerConfig{Failures: 5, Cooldown: 5 * time.Second})
if err != nil {
	return err
}
guarded := func(ctx context.Context, ids []int) (map[int]Customer, error) {
	return breaker.Get(ctx, func(ctx context.Context) (map[int]Customer, error) {
		return loadCustomers(ctx, ids)
	})
}
cfg := memo.Config[int, Customer]{Capacity: 10_000, TTL: time.Minute, Loader: guarded, StaleWhileRevalidate: 30 * time.Second}
```

While the breaker is open, a miss fails with `resil.ErrOpen` instead of waiting for the database.

### Spread out expirations

Entries written at the same moment, for example at startup, would also expire at the same moment and hit the database together. `Jitter` shortens each TTL by a random fraction:

```go
memo.Config[int, Customer]{Capacity: 10_000, TTL: time.Minute, Jitter: 0.1, Loader: loadCustomers} // TTLs between 54s and 60s
```

### Scale reads across cores

One lock protects each shard. When many goroutines use the cache at once, split it:

```go
memo.Config[int, Customer]{Capacity: 100_000, Loader: loadCustomers, Shards: runtime.GOMAXPROCS(0)}
```

Keys are spread over the shards by hash. Each shard holds `Capacity/Shards` entries and evicts on its own, so eviction order is exact within a shard only.

### Choose what to evict when the cache is full

| Policy | Evicts | Good for |
| --- | --- | --- |
| `memo.LRU` (default) | the entry read least recently | most workloads |
| `memo.LFU` | the least frequently used entry, halving counts after max(128, 8 × current entries) uses per shard | a stable set of popular keys |
| `memo.FIFO` | the oldest entry | data that simply ages out |

### Bound the cache by bytes

Entries of very different sizes, such as HTTP response bodies, are better bounded by their total size than by their number. Give a `Weigher` that returns an entry's cost and a `MaxCost` for the total:

```go
responses, _ := memo.New(memo.Config[string, []byte]{
	MaxCost: 64 << 20, // 64 MiB of bodies
	Weigher: func(key string, body []byte) int64 { return int64(len(key) + len(body)) },
	TTL:     time.Minute,
})
```

When a write would exceed `MaxCost`, memo evicts entries in `Policy` order until the new one fits, so one large entry may push out several small ones. `Capacity` is optional then; set it as well to also cap the number of entries. `Cost` returns the current total.

An entry that costs more than `MaxCost` on its own is never cached: `Set` stores nothing and removes the key's old entry, and a load returns the value to its callers without storing it, so the next `Get` loads it again. With `Shards`, each shard gets `MaxCost/Shards`, rounded up, and that is the limit an entry must fit: keep the largest entry well below it.

### Use it without a loader

memo also works as a plain key-value cache. Without a `Loader`, `Get` reports `found == false` on a miss and you fill the cache yourself:

```go
orders, _ := memo.New(memo.Config[int, string]{Capacity: 1_000, TTL: 30 * time.Minute})
orders.Set(42, "shipped")
status, found, _ := orders.Get(ctx, 42)
```

### Measure hit ratio and loads

`Cache.Stats` returns counters that only grow: hits, misses, Loader calls by outcome with their total time, evictions and expirations. Read them from a metrics callback, or record them with [`otelmemo`](https://github.com/luminyra/obs/tree/main/otelmemo) for OpenTelemetry:

```go
st := users.Stats()
ratio := float64(st.Hits) / float64(st.Hits+st.Misses)
```

Only `Get` and `GetMany` count hits and misses; `Peek`, `Has` and `All` do not. A key cached as missing counts as a hit, since no load was needed. Counting adds no allocation and no lock: the counters sit under the shard lock a lookup already holds.

### Test code that depends on time

memo reads the clock through the `time` package, so the standard `testing/synctest` package can move time forward in tests without sleeping:

```go
synctest.Test(t, func(t *testing.T) {
	cache.Set("k", "v")
	time.Sleep(2 * time.Minute) // instant inside the bubble
	if cache.Has("k") {
		t.Fatal("entry should have expired")
	}
})
```

## Distributed caching

The settings for sharing a cache between processes live in `Config.Distributed`, a `*memo.DistributedConfig`; leave it nil for a local cache. Local cache and loader settings stay directly in `Config`:

```go
cache, err := memo.New(memo.Config[string, Customer]{
	Capacity: 10_000,
	TTL:      time.Minute,
	Loader:   loadCustomers,
	Distributed: &memo.DistributedConfig[string, Customer]{
		Remote:      remote,      // shared second level, optional
		Broadcaster: broadcaster, // invalidation between replicas, optional
		Codec:       codec,       // Key always; Encode and Decode with Remote
		OnError:     func(op string, keys []string, err error) { log.Printf("memo %s: %v", op, err) },
	},
})
```

Use [memo/nats](nats) when you already run NATS, or [memo/redis](redis) when you already run Redis (for example for ward rate limits). Both implement the same interfaces. Switch the constructors in your composition root. Each replica needs its own Broadcaster instance per cache and a common namespace, key format and value schema. Use unique deterministic UTF-8 strings for Codec.Key. Incoming notifications use a reverse index to match keys without calling Codec.Key under shard locks.

- For invalidation alone, set `Distributed.Broadcaster` and `Distributed.Codec.Key`. After committing a database change, call `err := cache.Invalidate(ctx, keys...)`. It always evicts locally, then deletes from Remote and publishes even if deletion failed. Handle the joined error separately from the committed write. Delivery is asynchronous and best effort. A missed message leaves old local data until TTL expiry. Reconnection purges the entire local cache, which can cause a burst of misses.
- For a shared second level, set `Loader` and `Distributed.Remote`, with `Codec.Key`, `Encode` and `Decode`. Coalesced misses and background refreshes read L2 once per batch. Only remaining keys go to the loader. CacheMissing enables negative entries at both levels. Corrupt values are evicted and reloaded. Write-back is synchronous with a separate `Distributed.Timeout` per operation (default 100 ms), outside the loader timeout. Remote errors reach `Distributed.OnError` (get, set, delete or publish), never Get. Callbacks must be concurrency safe and return promptly. Clients must honor cancellation to release resources and prevent late writes.
- `Distributed.RemoteTTL` defaults to `TTL` and must cover it. Zero local TTL means infinite, so use finite TTLs for eventual recovery. A remote hit caps local freshness at the reported remaining lifetime. When the adapter has no expiry information, a failed invalidation can leave stale data for up to RemoteTTL plus local TTL and any stale window. Invalidation does not fence concurrent database reads across processes.
- With `Remote`, `Invalidate` schedules a second delete by default to catch late writes. A zero `Distributed.InvalidateRedelay` uses twice `Distributed.Timeout` (200 ms by default). A positive value sets the delay. A negative value disables delayed cleanup. Local caches and caches with only a broadcaster start no cleanup worker.
- One worker per enabled cache coalesces keys, deletes them again, evicts local refills and repeats the notification when a broadcaster is present. Peers with recent or pending writes also schedule a delete. This can evict a fresh refill. Background failures go to `Distributed.OnError`. Call `Close` to cancel pending work. Keep finite TTLs to cover writes later than the delay and missed notifications.
- Shared caches index encoded keys for both entries and loads. Codec and remote operation panics are reported as failures of the corresponding operation. Keys must be unique, deterministic and valid UTF-8 for the bundled broadcasters. Monitor RemoteGetErrors, RemoteSetErrors, RemoteDeleteErrors and RemotePublishErrors for the breakdown.
- Set, SetWithTTL, Delete and Purge stay local. There is no distributed Store because the loader reads the committed source of truth. Close stops subscriptions and leaves connections with their owner. Stats counts RemoteHits, RemoteMisses, InvalidationsSent and InvalidationsReceived by key, and RemoteErrors by failure.

See [the runnable two-replica example](example_test.go) for the full lifecycle.

## How it works

- A `Cache` is safe for concurrent use. Concurrent misses for the same key wait for **one** loader call, and a caller that gives up (its context ends) does not cancel the load for the others.
- The loader runs with a background context, detached from any single request. It ends after `LoadTimeout`, if set, or when `Close` is called; after `Close`, misses fail with `ErrClosed` without calling the loader. A miss whose context has already ended returns `context.Cause(ctx)` without starting a load; cached values are still returned.
- `Set`, `SetWithTTL`, `Delete` and `Purge` win over a load that is running for the same key: its result still goes to the callers waiting for it, but is not stored over the newer write or deletion, and a later miss starts a fresh load. A negative TTL in `SetWithTTL` means the value has already expired, so the key is removed.
- Every load finishes its waiters however the loader ends. A loader error is returned to each of them; a loader that calls `runtime.Goexit` fails the load with `conc.ErrGoexit`; a loader panic re-panics in the waiting callers as a `conc.Panic` with the original stack; if nobody is waiting, it goes to `OnLoadError`, or to `slog` when that is unset. A `Weigher` panic while weighing loaded values fails the load the same way. A panic in `OnLoadError` or `OnError` is logged with `slog` instead of ending the program.
- `MaxConcurrentLoads` caps the number of loader calls running at once. Loads beyond the cap queue in arrival order, and their callers can still give up through their contexts. A loader may read other keys from its own cache if it passes on the context it received: those nested loads skip the cap instead of waiting for the slot the loader holds.
- A background reload under `StaleWhileRevalidate` has no caller waiting for it, so a loader panic there goes to `OnLoadError`, or is logged with `slog` when that is unset, and never ends the program; `OnLoadError` also reports every failed load. `GetMany` reloads the expired keys it serves with one loader call, together with its misses.
- Expired entries are removed lazily, when they are read or evicted, so `Len` and `Cost` may briefly include them.
- With a `Weigher`, writes and loads are weighed outside the shard lock. Make the callback concurrency safe. Overwriting a key replaces its cost; if the entry grew past the budget, other entries are evicted, never the entry just written. A key cached as missing is weighed with the zero value, and a negative cost counts as zero. Reads never call the `Weigher`, so a hit costs the same with or without one.
- `Peek`, `Has` and `All` read the cache without loading and without changing the eviction order.
- `All` copies one shard at a time under that shard's lock and yields the copies with no lock held, so the loop body may use the cache and memory grows with the largest shard, not the whole cache. Each shard is seen as it was when iteration reached it; shards are not seen at the same moment, so `All` is not a snapshot of a cache with several shards. Every key is yielded at most once.
- One mutex protects each shard, one shard by default. Under heavy concurrent use, set `Shards`; see [Performance](#performance).

## Performance

Current Apple M4 results with Go 1.27.5, medians of five 400 ms runs. LFU includes frequency aging and the periodic linear heap rebuild under the shard lock.

| Operation | Time | Allocations |
| --- | ---: | ---: |
| Local Get hit | 14.87 ns | 0 |
| Set with LRU eviction | 50.95 ns | 0 |
| Set with LFU eviction | 120.1 ns | 0 |
| Broadcast one invalidation and reinsert in a 100,000-entry cache | 194.7 ns | 0 |

Local-only comparison on Apple M4, Go 1.27.5, median of 11 alternating runs per binary, 400 ms per benchmark. Both operations measured 0 B/op and 0 allocs/op on both versions.

| Benchmark | v0.4.0 | v0.5.0 |
| --- | ---: | ---: |
| GetHit | 16.21 ns | 16.15 ns |
| SetWithEviction/LRU | 50.07 ns | 49.50 ns |

Measured with the benchmarks in this repository (`make bench`; Go 1.27.4, linux/arm64, 5 CPUs, median of 6 runs). Run them on your hardware for numbers that matter to you.

| Operation | Time | Allocations |
| --- | --- | --- |
| `Get`, cache hit | 16 ns | 0 |
| `GetMany`, 64 keys, all hits | 1.7 µs (26 ns per key) | 4 |
| `Set` into a full cache, LRU or FIFO eviction | 43 ns | 0 |
| `Set` into a full cache, LFU eviction | 109 ns | 0 |
| `Get`, cache hit, `MaxCost` with a `Weigher` | 16 ns | 0 |
| `Set` into a full 1 MiB `MaxCost` cache, LRU or FIFO eviction | 44 ns | 0 |
| `Set` into a full 1 MiB `MaxCost` cache, LFU eviction | 110 ns | 0 |
| `Get` from 5 goroutines at once, one shard | 97 ns per call | 0 |
| `Get` from 5 goroutines at once, `Shards: 16` | 68 ns per call | 0 |

Entries live in one slice and link to each other by index, so writes and evictions reuse memory instead of allocating. A hit without a TTL does not even read the clock. Under concurrent load, a shard's lock is the bottleneck: use `Shards`, and note that LRU and LFU record every hit, while FIFO reads leave the eviction order untouched and scale best.

## API at a glance

| Task | API |
| --- | --- |
| Create | `New(Config)` |
| Read through the loader | `Get`, `GetMany` |
| Read without loading | `Peek`, `Has`, `All`, `Len`, `Cost` |
| Bound by size | `Config.MaxCost`, `Config.Weigher` |
| Write and remove | `Set`, `SetWithTTL`, `Delete`, `Purge` |
| Stop loading | `Close` |
| Measure | `Stats` |

The [Go package reference](https://pkg.go.dev/github.com/luminyra/memo) documents the API. The [runnable examples](example_test.go) cover batched and coalesced loads, eviction policies, a size-bounded cache, and concurrent inventory writes to a sharded cache. Run them with `make examples`.

## Versioning

memo follows [semantic versioning](https://semver.org). Until v1.0.0, a minor release may change the API; every change is listed in the [changelog](CHANGELOG.md). It supports the two most recent Go releases, starting with Go 1.27.

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md), and report security issues as described in the [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

memo was inspired by [samber/hot](https://github.com/samber/hot) and the HTTP `stale-while-revalidate` directive. It is released under the [MIT License](LICENSE).
