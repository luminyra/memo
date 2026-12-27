package memo

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
)

func mustNew[K comparable, V any](t *testing.T, cfg Config[K, V]) *Cache[K, V] {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestConfigValidation(t *testing.T) {
	loader := func(context.Context, []int) (map[int]int, error) { return nil, nil }
	tests := []struct {
		name string
		cfg  Config[int, int]
	}{
		{name: "capacity", cfg: Config[int, int]{}},
		{name: "policy", cfg: Config[int, int]{Capacity: 1, Policy: Policy(9)}},
		{name: "jitter", cfg: Config[int, int]{Capacity: 1, Jitter: 1}},
		{name: "ttl", cfg: Config[int, int]{Capacity: 1, TTL: -1}},
		{name: "missing without loader", cfg: Config[int, int]{Capacity: 1, CacheMissing: true}},
		{name: "negative stale window", cfg: Config[int, int]{Capacity: 1, StaleWhileRevalidate: -1}},
		{name: "negative max loads", cfg: Config[int, int]{Capacity: 1, Loader: loader, MaxConcurrentLoads: -1}},
		{name: "max loads without loader", cfg: Config[int, int]{Capacity: 1, MaxConcurrentLoads: 1}},
		{name: "stale without ttl", cfg: Config[int, int]{Capacity: 1, Loader: loader, StaleWhileRevalidate: time.Second}},
		{name: "negative load timeout", cfg: Config[int, int]{Capacity: 1, Loader: loader, LoadTimeout: -1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := New(tt.cfg); err == nil || !strings.HasPrefix(err.Error(), "memo: invalid config: ") {
				t.Errorf("New accepted an invalid config: %v", err)
			}
		})
	}
}

func TestInvalidKeys(t *testing.T) {
	for _, tt := range []struct {
		name string
		key  any
	}{
		{"NaN", math.NaN()},
		{"nested NaN", [1]float64{math.NaN()}},
		{"unhashable", []int{1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := mustNew(t, Config[any, int]{Capacity: 1, Loader: func(context.Context, []any) (map[any]int, error) {
				return map[any]int{"miss": 2}, nil
			}})
			c.Set("hit", 1)
			for name, op := range map[string]func(){
				"Set":        func() { c.Set(tt.key, 0) },
				"Get":        func() { c.Get(t.Context(), tt.key) },
				"Peek":       func() { c.Peek(tt.key) },
				"Delete":     func() { c.Delete(tt.key) },
				"GetMany":    func() { c.GetMany(t.Context(), []any{"miss", tt.key}) },
				"Invalidate": func() { c.Invalidate(t.Context(), "hit", tt.key) },
			} {
				if catchPanic(op) == nil {
					t.Fatalf("%s accepted an invalid key", name)
				}
			}
			if !c.Has("hit") || c.Stats().Misses != 0 {
				t.Fatal("a rejected batch changed the cache")
			}
			// No abandoned load should block the next read or eviction.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if v, ok, err := c.Get(ctx, "miss"); err != nil || !ok || v != 2 || c.Has("hit") {
				t.Fatalf("Get after panic = %d, %t, %v", v, ok, err)
			}
		})
	}
}

func TestTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := mustNew(t, Config[string, int]{Capacity: 10, TTL: time.Minute})
		c.Set("a", 1)
		c.SetWithTTL("forever", 2, 0)

		time.Sleep(59 * time.Second)
		if !c.Has("a") {
			t.Fatal("entry expired early")
		}
		time.Sleep(time.Second)
		if _, found, _ := c.Get(t.Context(), "a"); found {
			t.Fatal("expired entry returned")
		}
		if c.Len() != 1 || !c.Has("forever") {
			t.Fatal("expired entry not removed or eternal entry lost")
		}
	})
}

func TestJitterShortensTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := mustNew(t, Config[int, int]{Capacity: 100, TTL: time.Minute, Jitter: 0.5})
		for i := range 100 {
			c.Set(i, i)
		}
		sh := &c.shards[0]
		for _, i := range sh.store.index {
			ttl := time.Duration(sh.store.nodes[i].expires - c.now())
			if ttl <= 30*time.Second || ttl > time.Minute {
				t.Fatalf("ttl with jitter = %s", ttl)
			}
		}
	})
}

func TestLoaderCoalescesConcurrentMisses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		loader := func(_ context.Context, keys []string) (map[string]int, error) {
			calls.Add(1)
			<-release
			return map[string]int{keys[0]: len(keys[0])}, nil
		}
		c := mustNew(t, Config[string, int]{Capacity: 10, Loader: loader})

		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				if v, found, err := c.Get(t.Context(), "abc"); v != 3 || !found || err != nil {
					t.Errorf("Get = %d, %t, %v", v, found, err)
				}
			})
		}
		synctest.Wait() // every Get is now waiting on the same load
		close(release)
		wg.Wait()
		if calls.Load() != 1 {
			t.Fatalf("loader calls = %d, want 1", calls.Load())
		}
		if !c.Has("abc") {
			t.Fatal("loaded value not cached")
		}
	})
}

func TestGetManyBatchesMisses(t *testing.T) {
	var batches [][]int
	var mu sync.Mutex
	loader := func(_ context.Context, ids []int) (map[int]string, error) {
		mu.Lock()
		batches = append(batches, slices.Clone(ids))
		mu.Unlock()
		users := make(map[int]string)
		for _, id := range ids {
			if id < 100 {
				users[id] = "user"
			}
		}
		return users, nil
	}
	c := mustNew(t, Config[int, string]{Capacity: 10, Loader: loader, CacheMissing: true})
	c.Set(1, "cached")

	got, err := c.GetMany(t.Context(), []int{1, 2, 3, 2, 404})
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, map[int]string{1: "cached", 2: "user", 3: "user"}) {
		t.Errorf("GetMany = %v", got)
	}
	if len(batches) != 1 || !slices.Equal(batches[0], []int{2, 3, 404}) {
		t.Errorf("loader batches = %v, want one batch [2 3 404]", batches)
	}

	// Everything is cached now, including the missing key 404.
	if got, _ := c.GetMany(t.Context(), []int{2, 404}); !maps.Equal(got, map[int]string{2: "user"}) || len(batches) != 1 {
		t.Errorf("second GetMany = %v after %d batches", got, len(batches))
	}

	noLoader := mustNew(t, Config[int, string]{Capacity: 10})
	noLoader.Set(1, "a")
	if got, err := noLoader.GetMany(t.Context(), []int{1, 2}); err != nil || !maps.Equal(got, map[int]string{1: "a"}) {
		t.Errorf("GetMany without loader = %v, %v", got, err)
	}
}

func TestLoaderCanSortKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := map[int]string{1: "Alice", 2: "Bob"}
		release := make(chan struct{})
		c := mustNew(t, Config[int, string]{Capacity: 10, Shards: 4, Loader: func(_ context.Context, keys []int) (map[int]string, error) {
			slices.Sort(keys)
			<-release
			return want, nil
		}})
		var wg sync.WaitGroup
		wg.Go(func() {
			if got, err := c.GetMany(t.Context(), []int{2, 1}); err != nil || !maps.Equal(got, want) {
				t.Errorf("GetMany = %v, %v, want %v", got, err, want)
			}
		})
		synctest.Wait()
		wg.Go(func() {
			if v, ok, err := c.Get(t.Context(), 1); err != nil || !ok || v != want[1] {
				t.Errorf("joined Get = %q, %t, %v", v, ok, err)
			}
		})
		synctest.Wait()
		close(release)
		wg.Wait()
		if c.Stats().LoadSuccesses != 1 || !maps.Equal(maps.Collect(c.All()), want) {
			t.Fatal("expected one batch with each value stored under its own key")
		}
	})
}

func TestGetManyErrors(t *testing.T) {
	boom := errors.New("boom")
	failing := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(context.Context, []int) (map[int]int, error) {
		return nil, boom
	}})
	failing.Set(1, 1)
	got, err := failing.GetMany(t.Context(), []int{1, 2, 3})
	if !errors.Is(err, boom) || strings.Count(err.Error(), "boom") != 1 || !maps.Equal(got, map[int]int{1: 1}) {
		t.Errorf("GetMany = %v, %v", got, err)
	}

	block := make(chan struct{})
	defer close(block)
	slow := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(context.Context, []int) (map[int]int, error) {
		<-block
		return nil, nil
	}})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := slow.GetMany(ctx, []int{1}); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled GetMany error = %v", err)
	}
}

func TestLoaderErrorAndCancel(t *testing.T) {
	boom := errors.New("boom")
	c := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(context.Context, []int) (map[int]int, error) {
		return nil, boom
	}})
	if _, _, err := c.Get(t.Context(), 1); !errors.Is(err, boom) {
		t.Fatalf("Get error = %v", err)
	}

	block := make(chan struct{})
	defer close(block)
	slow := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(context.Context, []int) (map[int]int, error) {
		<-block
		return nil, nil
	}})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := slow.Get(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Get error = %v", err)
	}
}

func TestGetWithoutLoader(t *testing.T) {
	c := mustNew(t, Config[int, int]{Capacity: 1})
	if _, found, err := c.Get(t.Context(), 1); found || err != nil {
		t.Fatalf("Get = %t, %v", found, err)
	}
}

func TestCacheMissing(t *testing.T) {
	var calls atomic.Int32
	loader := func(context.Context, []int) (map[int]int, error) {
		calls.Add(1)
		return map[int]int{}, nil
	}
	c := mustNew(t, Config[int, int]{Capacity: 10, Loader: loader, CacheMissing: true})
	for range 3 {
		if _, found, err := c.Get(t.Context(), 7); found || err != nil {
			t.Fatalf("Get = %t, %v", found, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("loader calls = %d, want 1", calls.Load())
	}
	if c.Has(7) {
		t.Fatal("missing key reported as present")
	}

	uncached := mustNew(t, Config[int, int]{Capacity: 10, Loader: loader})
	uncached.Get(t.Context(), 7)
	if uncached.Len() != 0 {
		t.Fatal("a missing key was cached without CacheMissing")
	}
}

func TestStaleWhileRevalidate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var version atomic.Int32
		loader := func(context.Context, []string) (map[string]int32, error) {
			return map[string]int32{"k": version.Add(1)}, nil
		}
		c := mustNew(t, Config[string, int32]{
			Capacity:             10,
			TTL:                  time.Minute,
			Loader:               loader,
			StaleWhileRevalidate: time.Minute,
		})

		if v, _, _ := c.Get(t.Context(), "k"); v != 1 {
			t.Fatalf("first Get = %d", v)
		}
		time.Sleep(90 * time.Second) // expired, inside the revalidation window
		if v, found, _ := c.Get(t.Context(), "k"); v != 1 || !found {
			t.Fatalf("stale Get = %d, %t", v, found)
		}
		synctest.Wait() // the background reload has finished
		if v, ok := c.Peek("k"); !ok || v != 2 {
			t.Fatalf("value after revalidation = %d, %t", v, ok)
		}

		time.Sleep(3 * time.Minute) // past the revalidation window
		if v, _, _ := c.Get(t.Context(), "k"); v != 3 {
			t.Fatalf("Get after the window must load synchronously, got %d", v)
		}
	})
}

func TestAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loader := func(context.Context, []int) (map[int]int, error) { return nil, nil }
		c := mustNew(t, Config[int, int]{Capacity: 10, TTL: time.Minute, Loader: loader, CacheMissing: true})
		c.Set(1, 10)
		c.SetWithTTL(2, 20, time.Second)
		c.Get(t.Context(), 3) // cached as missing

		time.Sleep(2 * time.Second)
		if got := maps.Collect(c.All()); !maps.Equal(got, map[int]int{1: 10}) {
			t.Errorf("All = %v", got)
		}
		for range c.All() {
			break // stopping early must be safe
		}
	})
}

func TestAllReadsShardsAsItGoes(t *testing.T) {
	c := mustNew(t, Config[int, int]{Capacity: 1000, Shards: 8})
	entries := c.All() // nothing is read yet
	for i := range 100 {
		c.Set(i, i)
	}
	seen := make(map[int]int)
	first := true
	for k, v := range entries {
		if _, dup := seen[k]; dup {
			t.Fatalf("key %d yielded twice", k)
		}
		seen[k] = v
		if first {
			// No lock is held: the body may write the cache. The shard
			// being yielded was copied already, so its keys keep their
			// old values; keys of later shards show the new ones.
			first = false
			for i := range 100 {
				c.Set(i, i+1000)
			}
			c.Set(100, 1100)
		}
	}
	if len(seen) < 100 || len(seen) > 101 {
		t.Fatalf("All yielded %d keys, want 100 or 101", len(seen))
	}
	var old int
	for k, v := range seen {
		switch v {
		case k:
			old++
		case k + 1000:
		default:
			t.Fatalf("key %d has value %d", k, v)
		}
	}
	// Only the shards copied before the writes, here the first, keep old
	// values; with 8 shards and 100 keys some later shard sees the new ones.
	if old == 0 || old == len(seen) {
		t.Fatalf("%d of %d keys kept their old value", old, len(seen))
	}
	// A new range starts afresh and sees every write.
	for k, v := range entries {
		if v != k+1000 {
			t.Fatalf("second range: key %d has value %d", k, v)
		}
	}
}

func TestAllSingleShardIsASnapshot(t *testing.T) {
	c := mustNew(t, Config[int, int]{Capacity: 10})
	c.Set(1, 1)
	c.Set(2, 2)
	got := make(map[int]int)
	for k, v := range c.All() {
		got[k] = v
		c.Delete(1)
		c.Delete(2)
		c.Set(3, 3)
	}
	if !maps.Equal(got, map[int]int{1: 1, 2: 2}) {
		t.Fatalf("All = %v, want the entries at the start of the range", got)
	}
}

func TestDeleteAndPurge(t *testing.T) {
	c := mustNew(t, Config[int, int]{Capacity: 10, Policy: LFU})
	c.Set(1, 1)
	c.Set(2, 2)
	if !c.Delete(1) || c.Delete(1) || c.Has(1) {
		t.Fatal("Delete mismatch")
	}
	c.Purge()
	if c.Len() != 0 || c.Has(2) {
		t.Fatal("Purge left entries")
	}
	c.Set(3, 3) // evictor must be usable after Purge
	if !c.Has(3) {
		t.Fatal("Set after Purge failed")
	}
}

func BenchmarkGetHit(b *testing.B) {
	c, _ := New(Config[int, int]{Capacity: 1024})
	for i := range 1024 {
		c.Set(i, i)
	}
	ctx := b.Context()
	i := 0
	for b.Loop() {
		c.Get(ctx, i&1023)
		i++
	}
}

func BenchmarkGetHitParallel(b *testing.B) {
	c, _ := New(Config[int, int]{Capacity: 1024})
	for i := range 1024 {
		c.Set(i, i)
	}
	ctx := b.Context()
	var seed atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		// Each goroutine reads its own random sequence of keys, as
		// independent requests would.
		rng := rand.New(rand.NewPCG(seed.Add(1), 0))
		for pb.Next() {
			c.Get(ctx, rng.IntN(1024))
		}
	})
}

func BenchmarkSetWithEviction(b *testing.B) {
	for _, policy := range []Policy{LRU, LFU, FIFO} {
		b.Run(policy.String(), func(b *testing.B) {
			c, _ := New(Config[int, int]{Capacity: 1024, Policy: policy})
			i := 0
			for b.Loop() {
				c.Set(i, i) // every new key past 1024 evicts one entry
				i++
			}
		})
	}
}

func BenchmarkGetManyHit(b *testing.B) {
	c, _ := New(Config[int, int]{Capacity: 1024, Loader: func(context.Context, []int) (map[int]int, error) { return nil, nil }})
	keys := make([]int, 64)
	for i := range keys {
		keys[i] = i
		c.Set(i, i)
	}
	ctx := b.Context()
	for b.Loop() {
		c.GetMany(ctx, keys)
	}
}

func TestShards(t *testing.T) {
	if _, err := New(Config[int, int]{Capacity: 1, Shards: -1}); err == nil {
		t.Fatal("negative Shards accepted")
	}

	var batches [][]int
	var mu sync.Mutex
	loader := func(_ context.Context, ids []int) (map[int]int, error) {
		mu.Lock()
		batches = append(batches, slices.Clone(ids))
		mu.Unlock()
		values := make(map[int]int, len(ids))
		for _, id := range ids {
			values[id] = id * 10
		}
		return values, nil
	}
	// Each shard holds Capacity/Shards entries and keys are spread by a
	// random seed, so give every shard room for all 40 keys: an eviction
	// would make the checks below flaky.
	c := mustNew(t, Config[int, int]{Capacity: 4 * 40, Shards: 4, Loader: loader})
	for i := range 32 {
		c.Set(i, i)
	}
	if c.Len() != 32 {
		t.Fatalf("Len = %d", c.Len())
	}
	for i := range 32 {
		if v, ok := c.Peek(i); !ok || v != i {
			t.Fatalf("Peek(%d) = %d, %t", i, v, ok)
		}
	}
	// Misses spread over every shard still load in one call.
	got, err := c.GetMany(t.Context(), []int{100, 101, 102, 103, 104, 105, 106, 107})
	if err != nil || len(got) != 8 || got[105] != 1050 || len(batches) != 1 {
		t.Fatalf("GetMany = %v, %v after %d batches", got, err, len(batches))
	}
	if !c.Delete(3) || c.Has(3) {
		t.Fatal("Delete across shards failed")
	}
	if n := len(maps.Collect(c.All())); n != 39 {
		t.Fatalf("All has %d entries, want 39", n)
	}
	c.Purge()
	if c.Len() != 0 {
		t.Fatalf("Len after Purge = %d", c.Len())
	}
}

func TestShardCapacityIsBounded(t *testing.T) {
	c := mustNew(t, Config[int, int]{Capacity: 10, Shards: 4}) // 3 entries per shard
	for i := range 1000 {
		c.Set(i, i)
	}
	if n := c.Len(); n > 12 {
		t.Fatalf("Len = %d, want at most 4 shards × 3 entries", n)
	}
}

func BenchmarkGetHitParallelSharded(b *testing.B) {
	c, _ := New(Config[int, int]{Capacity: 1024, Shards: 16})
	for i := range 1024 {
		c.Set(i, i)
	}
	ctx := b.Context()
	var seed atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		// Each goroutine reads its own random sequence of keys, as
		// independent requests would.
		rng := rand.New(rand.NewPCG(seed.Add(1), 0))
		for pb.Next() {
			c.Get(ctx, rng.IntN(1024))
		}
	})
}

func TestLoaderAbnormalExit(t *testing.T) {
	t.Run("goexit", func(t *testing.T) {
		c := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(context.Context, []int) (map[int]int, error) {
			runtime.Goexit()
			return nil, nil
		}})
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, _, err := c.Get(ctx, 1); !errors.Is(err, conc.ErrGoexit) {
			t.Fatalf("Get error = %v, want ErrGoexit", err)
		}
		got, err := c.GetMany(ctx, []int{2, 3})
		if !errors.Is(err, conc.ErrGoexit) || len(got) != 0 {
			t.Fatalf("GetMany = %v, %v, want ErrGoexit", got, err)
		}
	})
	t.Run("panic", func(t *testing.T) {
		var calls atomic.Int32
		c := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(_ context.Context, keys []int) (map[int]int, error) {
			if calls.Add(1) == 1 {
				panic("loader bug")
			}
			return map[int]int{keys[0]: 10}, nil
		}})
		p, ok := catchPanic(func() { _, _, _ = c.Get(t.Context(), 1) }).(conc.Panic)
		if !ok || p.Value != "loader bug" || !strings.Contains(p.Stack, "TestLoaderAbnormalExit") {
			t.Fatalf("Get panic = %#v, want conc.Panic from the loader", p)
		}
		// The failed load left nothing behind, so the next Get loads again.
		if v, found, err := c.Get(t.Context(), 1); v != 10 || !found || err != nil {
			t.Fatalf("Get after panic = %d, %t, %v", v, found, err)
		}
	})
	t.Run("panic in GetMany", func(t *testing.T) {
		var calls atomic.Int32
		c := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(_ context.Context, keys []int) (map[int]int, error) {
			if calls.Add(1) == 1 {
				clear(keys)
				panic("batch bug")
			}
			return map[int]int{1: 10, 2: 20}, nil
		}})
		if p, ok := catchPanic(func() { _, _ = c.GetMany(t.Context(), []int{1, 2}) }).(conc.Panic); !ok || p.Value != "batch bug" {
			t.Fatalf("GetMany panic = %#v", p)
		}
		if got, err := c.GetMany(t.Context(), []int{1, 2}); err != nil || !maps.Equal(got, map[int]int{1: 10, 2: 20}) {
			t.Fatalf("GetMany after panic = %v, %v", got, err)
		}
	})
}

func catchPanic(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

func TestEndedContextStartsNoLoad(t *testing.T) {
	var calls atomic.Int32
	c := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(_ context.Context, keys []int) (map[int]int, error) {
		calls.Add(1)
		return nil, nil
	}})
	c.Set(1, 1)
	cause := errors.New("request gone")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)

	if v, found, err := c.Get(ctx, 1); v != 1 || !found || err != nil {
		t.Fatalf("hit with ended ctx = %d, %t, %v", v, found, err)
	}
	if _, _, err := c.Get(ctx, 2); !errors.Is(err, cause) {
		t.Fatalf("miss with ended ctx error = %v, want cause", err)
	}
	got, err := c.GetMany(ctx, []int{1, 2})
	if !errors.Is(err, cause) || !maps.Equal(got, map[int]int{1: 1}) {
		t.Fatalf("GetMany with ended ctx = %v, %v", got, err)
	}
	if got, err := c.GetMany(ctx, []int{1}); err != nil || got[1] != 1 {
		t.Fatalf("GetMany hits with ended ctx = %v, %v", got, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("loader calls = %d, want 0", calls.Load())
	}
}

func TestEndedContextSkipsBackgroundReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := mustNew(t, Config[int, int]{
			Capacity: 2, TTL: time.Minute, StaleWhileRevalidate: time.Minute,
			Loader: func(context.Context, []int) (map[int]int, error) { return nil, nil },
		})
		c.Set(1, 10)
		c.Set(2, 20)
		time.Sleep(90 * time.Second)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if v, ok, err := c.Get(ctx, 1); v != 10 || !ok || err != nil {
			t.Fatalf("stale Get = %d, %t, %v", v, ok, err)
		}
		if got, err := c.GetMany(ctx, []int{2, 3}); !errors.Is(err, context.Canceled) || !maps.Equal(got, map[int]int{2: 20}) {
			t.Fatalf("stale GetMany = %v, %v", got, err)
		}
		synctest.Wait()
		if n := c.Stats().LoadSuccesses; n != 0 {
			t.Fatalf("canceled callers started %d background reloads", n)
		}
	})
}

func TestCanceledWaitersLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		c := mustNew(t, Config[int, int]{Capacity: 10, Loader: func(_ context.Context, keys []int) (map[int]int, error) {
			<-release
			return nil, nil
		}})
		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 2)
		go func() { _, _, err := c.Get(ctx, 1); errs <- err }()
		go func() { _, err := c.GetMany(ctx, []int{2, 1, 3}); errs <- err }()
		synctest.Wait()
		cancel()
		for range 2 {
			if err := <-errs; !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled wait error = %v", err)
			}
		}
		for _, key := range []int{1, 2, 3} {
			sh := c.shardFor(key)
			sh.mu.Lock()
			if n := sh.inflight[key].waiters; n != 0 {
				t.Errorf("key %d has %d waiters after cancellation", key, n)
			}
			sh.mu.Unlock()
		}
		close(release)
		synctest.Wait()
		if c.Len() != 0 {
			t.Errorf("Len = %d after loads of missing keys", c.Len())
		}
	})
}

func TestMaxConcurrentLoads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var running, peak atomic.Int32
		release := make(chan struct{})
		c := mustNew(t, Config[int, int]{Capacity: 100, MaxConcurrentLoads: 2, Loader: func(_ context.Context, keys []int) (map[int]int, error) {
			n := running.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			<-release
			running.Add(-1)
			return map[int]int{keys[0]: keys[0]}, nil
		}})
		var wg sync.WaitGroup
		for key := range 5 {
			wg.Go(func() {
				if v, found, err := c.Get(t.Context(), key); v != key || !found || err != nil {
					t.Errorf("Get(%d) = %d, %t, %v", key, v, found, err)
				}
			})
		}
		synctest.Wait()
		if n := running.Load(); n != 2 {
			t.Fatalf("running loads = %d, want 2", n)
		}
		close(release)
		wg.Wait()
		if p := peak.Load(); p != 2 {
			t.Fatalf("peak concurrent loads = %d, want 2", p)
		}
	})
}

func TestNestedLoadsSkipTheLimit(t *testing.T) {
	// The Loader of "outer" holds the only slot and reads "inner" from its
	// own cache. Without skipping the limit, the inner load would wait for
	// that slot forever.
	t.Run("started", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var c *Cache[string, int]
			c = mustNew(t, Config[string, int]{Capacity: 8, MaxConcurrentLoads: 1, Loader: func(ctx context.Context, keys []string) (map[string]int, error) {
				if keys[0] == "outer" {
					v, _, err := c.Get(ctx, "inner")
					return map[string]int{"outer": v + 1}, err
				}
				return map[string]int{keys[0]: 1}, nil
			}})
			if v, _, err := c.Get(t.Context(), "outer"); err != nil || v != 2 {
				t.Fatalf("Get(outer) = %d, %v", v, err)
			}
		})
	})

	// An outside caller has already queued a load of "inner" for the slot
	// the outer Loader holds; the Loader joins that load.
	t.Run("joined", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			gate := make(chan struct{})
			var c *Cache[string, int]
			c = mustNew(t, Config[string, int]{Capacity: 8, MaxConcurrentLoads: 1, Loader: func(ctx context.Context, keys []string) (map[string]int, error) {
				if keys[0] == "outer" {
					<-gate
					values, err := c.GetMany(ctx, []string{"inner"})
					return map[string]int{"outer": values["inner"] + 1}, err
				}
				return map[string]int{keys[0]: 1}, nil
			}})
			outer := make(chan int, 1)
			go func() {
				v, _, _ := c.Get(t.Context(), "outer")
				outer <- v
			}()
			synctest.Wait() // the outer load holds the slot
			inner := make(chan int, 1)
			go func() {
				v, _, _ := c.Get(t.Context(), "inner")
				inner <- v
			}()
			synctest.Wait() // the inner load is queued for the slot
			close(gate)
			if v := <-outer; v != 2 {
				t.Errorf("Get(outer) = %d, want 2", v)
			}
			if v := <-inner; v != 1 {
				t.Errorf("Get(inner) = %d, want 1", v)
			}
		})
	})
}

func TestUnrelatedContextStillWaitsForTheLimit(t *testing.T) {
	// Only the context a Loader received marks its calls: another cache's
	// Loader context does not let a load skip this cache's limit.
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var running, peak int
		var mu sync.Mutex
		c := mustNew(t, Config[int, int]{Capacity: 8, MaxConcurrentLoads: 1, Loader: func(_ context.Context, keys []int) (map[int]int, error) {
			mu.Lock()
			running++
			peak = max(peak, running)
			mu.Unlock()
			<-release
			mu.Lock()
			running--
			mu.Unlock()
			return map[int]int{keys[0]: keys[0]}, nil
		}})
		other := mustNew(t, Config[int, int]{Capacity: 1, Loader: func(context.Context, []int) (map[int]int, error) { return nil, nil }})
		var wg sync.WaitGroup
		for i := range 3 {
			wg.Go(func() { _, _, _ = c.Get(other.loading, i) })
		}
		synctest.Wait()
		close(release)
		wg.Wait()
		if peak != 1 {
			t.Errorf("%d loads ran at once, want 1", peak)
		}
	})
}

func TestWritesInvalidateRunningLoads(t *testing.T) {
	for _, tc := range []struct {
		name      string
		write     func(c *Cache[string, int])
		wantValue int
		wantFound bool
	}{
		{"delete", func(c *Cache[string, int]) { c.Delete("k") }, 0, false},
		{"set", func(c *Cache[string, int]) { c.Set("k", 2) }, 2, true},
		{"negative ttl", func(c *Cache[string, int]) { c.SetWithTTL("k", 2, -time.Second) }, 0, false},
		{"purge", func(c *Cache[string, int]) { c.Purge() }, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var source atomic.Int32
				source.Store(1)
				release := make(chan struct{})
				var calls atomic.Int32
				c := mustNew(t, Config[string, int]{Capacity: 10, Loader: func(_ context.Context, keys []string) (map[string]int, error) {
					calls.Add(1)
					v := int(source.Load()) // read before the write below
					<-release
					return map[string]int{keys[0]: v}, nil
				}})
				got := make(chan int, 1)
				go func() {
					v, _, _ := c.Get(t.Context(), "k")
					got <- v
				}()
				synctest.Wait() // the Loader has read the old value
				source.Store(2)
				tc.write(c)
				// A miss after the write starts a fresh load instead of
				// joining the stale one.
				if tc.wantFound {
					if v, _, _ := c.Get(t.Context(), "k"); v != 2 {
						t.Fatalf("Get after the write = %d, want 2", v)
					}
				}
				close(release)
				if v := <-got; v != 1 {
					t.Fatalf("the waiting caller got %d, want the loaded 1", v)
				}
				synctest.Wait()
				if v, ok := c.Peek("k"); v != tc.wantValue || ok != tc.wantFound {
					t.Fatalf("Peek after the load = %d, %t; want %d, %t", v, ok, tc.wantValue, tc.wantFound)
				}
				if v, _, _ := c.Get(t.Context(), "k"); v != 2 {
					t.Fatalf("Get = %d, want the source's 2", v)
				}
				if tc.wantFound && calls.Load() != 1 {
					t.Fatalf("loader calls = %d, want 1", calls.Load())
				}
			})
		})
	}
}

func TestSetWithTTLEdges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := mustNew(t, Config[string, int]{Capacity: 10, TTL: time.Second})
		c.Set("old", 1)
		c.SetWithTTL("old", 2, -time.Minute)
		c.SetWithTTL("expired", 3, -time.Nanosecond)
		if c.Has("old") || c.Has("expired") || c.Len() != 0 {
			t.Fatalf("a negative ttl stored a value: len %d", c.Len())
		}
		c.SetWithTTL("long", 4, time.Duration(math.MaxInt64))
		time.Sleep(time.Hour)
		if v, ok := c.Peek("long"); !ok || v != 4 {
			t.Fatalf("Peek(long) = %d, %t; a huge ttl must not overflow into the past", v, ok)
		}
	})
}

func TestGetManyReloadsStaleKeysTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls, maxBatch atomic.Int64
		var round atomic.Int32
		c := mustNew(t, Config[int, int32]{Capacity: 1000, TTL: time.Minute, StaleWhileRevalidate: time.Minute,
			Loader: func(_ context.Context, keys []int) (map[int]int32, error) {
				calls.Add(1)
				maxBatch.Store(max(maxBatch.Load(), int64(len(keys))))
				r := round.Load()
				out := make(map[int]int32, len(keys))
				for _, k := range keys {
					out[k] = r
				}
				return out, nil
			}})
		keys := make([]int, 100)
		for i := range keys {
			keys[i] = i
		}
		if _, err := c.GetMany(t.Context(), keys); err != nil {
			t.Fatal(err)
		}
		calls.Store(0)
		maxBatch.Store(0)
		round.Store(1)
		time.Sleep(90 * time.Second) // expired, inside the revalidation window
		got, err := c.GetMany(t.Context(), append(keys, 100))
		if err != nil || len(got) != 101 || got[0] != 0 || got[100] != 1 {
			t.Fatalf("GetMany = %d values, %v; want the stale values and the loaded miss", len(got), err)
		}
		synctest.Wait()
		if calls.Load() != 1 || maxBatch.Load() != 101 {
			t.Fatalf("loader calls %d, largest batch %d; want one call for the 100 stale keys and the miss", calls.Load(), maxBatch.Load())
		}
		if v, _ := c.Peek(50); v != 1 {
			t.Fatalf("Peek after the reload = %d, want 1", v)
		}
	})
}

func TestOnLoadError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		var fail atomic.Bool
		type report struct {
			keys []string
			err  error
		}
		reports := make(chan report, 4)
		c := mustNew(t, Config[string, int]{
			Capacity: 10, TTL: time.Minute, StaleWhileRevalidate: time.Minute,
			Loader: func(context.Context, []string) (map[string]int, error) {
				if fail.Load() {
					panic(boom)
				}
				return map[string]int{"k": 1}, nil
			},
			OnLoadError: func(keys []string, err error) { reports <- report{keys, err} },
		})
		c.Get(t.Context(), "k")
		fail.Store(true)
		time.Sleep(90 * time.Second)
		// The background reload panics with nobody waiting: OnLoadError
		// takes it instead of the program ending.
		if v, _, _ := c.Get(t.Context(), "k"); v != 1 {
			t.Fatalf("stale Get = %d", v)
		}
		synctest.Wait()
		r := <-reports
		if _, ok := errors.AsType[conc.Panic](r.err); !ok || !errors.Is(r.err, boom) || !slices.Equal(r.keys, []string{"k"}) {
			t.Fatalf("OnLoadError(%v, %v), want the panic for k", r.keys, r.err)
		}
		if v, ok := c.Peek("k"); ok {
			t.Fatalf("Peek = %d after a failed reload; the stale value must expire", v)
		}
	})
}

func TestUnobservedPanicIsLogged(t *testing.T) {
	var logs strings.Builder
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	synctest.Test(t, func(t *testing.T) {
		var fail atomic.Bool
		c := mustNew(t, Config[string, int]{
			Capacity: 10, TTL: time.Minute, StaleWhileRevalidate: time.Minute,
			Loader: func(context.Context, []string) (map[string]int, error) {
				if fail.Load() {
					panic("reload bug")
				}
				return map[string]int{"k": 1}, nil
			},
		})
		c.Get(t.Context(), "k")
		fail.Store(true)
		time.Sleep(90 * time.Second)
		// Without OnLoadError the background panic is logged, not raised
		// again on the loading goroutine, which would end the program.
		if v, _, _ := c.Get(t.Context(), "k"); v != 1 {
			t.Fatalf("stale Get = %d", v)
		}
		synctest.Wait()
		if v, ok := c.Peek("k"); ok {
			t.Fatalf("Peek = %d after a failed reload; the stale value must expire", v)
		}
	})
	if !strings.Contains(logs.String(), "reload bug") {
		t.Fatalf("log = %q, want the Loader panic", logs.String())
	}
}

func TestLoadTimeoutAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		c := mustNew(t, Config[string, int]{
			Capacity: 10, LoadTimeout: time.Second, MaxConcurrentLoads: 1,
			Loader: func(ctx context.Context, keys []string) (map[string]int, error) {
				calls.Add(1)
				<-ctx.Done() // a stuck data source
				return nil, context.Cause(ctx)
			},
		})
		start := time.Now()
		if _, _, err := c.Get(t.Context(), "a"); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("Get = %v after %s, want the deadline after 1s", err, time.Since(start))
		}

		// Close cancels a running load and one waiting for its slot.
		errs := make(chan error, 2)
		for _, key := range []string{"b", "c"} {
			go func() {
				_, _, err := c.Get(t.Context(), key)
				errs <- err
			}()
		}
		synctest.Wait()
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := <-errs; !errors.Is(err, ErrClosed) {
				t.Fatalf("Get during Close = %v, want ErrClosed", err)
			}
		}
		if _, _, err := c.Get(t.Context(), "d"); err != ErrClosed {
			t.Fatalf("Get after Close = %v, want ErrClosed", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("loader calls = %d, want 2: no load runs after Close", calls.Load())
		}
		c.Set("e", 5)
		if v, ok := c.Peek("e"); !ok || v != 5 || c.Close() != nil {
			t.Fatal("a closed cache must still store entries and close again")
		}
	})
}

func TestLFUAdaptsToNewWorkingSet(t *testing.T) {
	c := mustNew(t, Config[int, int]{Capacity: 2, Shards: 1, Policy: LFU})
	c.Set(1, 1)
	for range 500 {
		c.Get(t.Context(), 1)
	}
	hits := 0
	for i := range 5000 {
		k := 2 + i%2
		if _, ok, _ := c.Get(t.Context(), k); ok {
			hits++
		} else {
			c.Set(k, k)
		}
	}
	if hits < 2500 {
		t.Fatalf("only %d hits after working set changed", hits)
	}
}
