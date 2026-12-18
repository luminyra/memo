package memo_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/memo"
	"github.com/luminyra/memo/memotest"
)

func Example() {
	customers := map[int]string{1: "alice", 2: "bob", 3: "carol"}
	loadCustomers := func(_ context.Context, ids []int) (map[int]string, error) {
		fmt.Println("loading customers", ids)
		found := make(map[int]string)
		for _, id := range ids {
			if name, ok := customers[id]; ok {
				found[id] = name
			}
		}
		return found, nil
	}
	cache, err := memo.New(memo.Config[int, string]{Capacity: 100, TTL: time.Minute, Loader: loadCustomers})
	if err != nil {
		panic(err)
	}

	for range 2 {
		name, found, err := cache.Get(context.Background(), 1)
		fmt.Println(name, found, err)
	}
	// Output:
	// loading customers [1]
	// alice true <nil>
	// alice true <nil>
}

func ExampleCache_Get_concurrent() {
	var loads atomic.Int32
	load := func(_ context.Context, skus []string) (map[string]int, error) {
		loads.Add(1)
		found := make(map[string]int)
		for _, sku := range skus {
			if sku == "SKU-A" {
				found[sku] = 12
			}
		}
		return found, nil
	}
	cache, err := memo.New(memo.Config[string, int]{Capacity: 100, Loader: load})
	if err != nil {
		panic(err)
	}

	var readers sync.WaitGroup
	start := make(chan struct{})
	for range 10 {
		readers.Go(func() {
			<-start
			if _, _, err := cache.Get(context.Background(), "SKU-A"); err != nil {
				panic(err)
			}
		})
	}
	close(start)
	readers.Wait()
	fmt.Println("inventory loads:", loads.Load())
	// Output: inventory loads: 1
}

func ExampleCache_GetMany() {
	customers := map[int]string{2: "bob", 3: "carol"}
	load := func(_ context.Context, ids []int) (map[int]string, error) {
		fmt.Println("one loader call for", ids)
		found := make(map[int]string)
		for _, id := range ids {
			if name, ok := customers[id]; ok {
				found[id] = name
			}
		}
		return found, nil
	}
	cache, err := memo.New(memo.Config[int, string]{Capacity: 100, Loader: load})
	if err != nil {
		panic(err)
	}
	cache.Set(1, "alice")

	found, err := cache.GetMany(context.Background(), []int{1, 2, 3, 404})
	if err != nil {
		panic(err)
	}
	for _, id := range slices.Sorted(maps.Keys(found)) {
		fmt.Println(id, found[id])
	}
	// Output:
	// one loader call for [2 3 404]
	// 1 alice
	// 2 bob
	// 3 carol
}

func ExampleConfig_cacheMissing() {
	load := func(_ context.Context, skus []string) (map[string]int, error) {
		fmt.Println("checking inventory for", skus)
		return nil, nil // no matching products
	}
	cache, err := memo.New(memo.Config[string, int]{
		Capacity: 100, TTL: time.Minute, Loader: load, CacheMissing: true,
	})
	if err != nil {
		panic(err)
	}
	for range 2 {
		_, found, err := cache.Get(context.Background(), "SKU-404")
		fmt.Println("found:", found, err)
	}
	// Output:
	// checking inventory for [SKU-404]
	// found: false <nil>
	// found: false <nil>
}

func ExamplePolicy() {
	for _, policy := range []memo.Policy{memo.LRU, memo.LFU, memo.FIFO} {
		cache, err := memo.New(memo.Config[string, int]{Capacity: 3, Policy: policy})
		if err != nil {
			panic(err)
		}
		cache.Set("SKU-A", 4)
		cache.Set("SKU-B", 3)
		cache.Set("SKU-C", 2)
		// B is read most often, C was read before A, and A was inserted first.
		for _, sku := range []string{"SKU-B", "SKU-B", "SKU-B", "SKU-C", "SKU-A"} {
			cache.Get(context.Background(), sku)
		}
		cache.Set("SKU-D", 1)
		kept := slices.Sorted(maps.Keys(maps.Collect(cache.All())))
		fmt.Println(policy, kept)
	}
	// Output:
	// LRU [SKU-A SKU-C SKU-D]
	// LFU [SKU-A SKU-B SKU-D]
	// FIFO [SKU-B SKU-C SKU-D]
}

func ExampleConfig_shards() {
	inventory, err := memo.New(memo.Config[string, int]{Capacity: 64, Shards: 4})
	if err != nil {
		panic(err)
	}
	var writers sync.WaitGroup
	for i := range 8 {
		writers.Go(func() {
			inventory.Set(fmt.Sprintf("SKU-%d", i), 10)
		})
	}
	writers.Wait()
	fmt.Println("cached products:", inventory.Len())
	// Output: cached products: 8
}

func ExampleConfig_maxCost() {
	// Cache rendered pages by their size: at most 1 KiB in total.
	pages, err := memo.New(memo.Config[string, []byte]{
		MaxCost: 1024,
		Weigher: func(path string, body []byte) int64 { return int64(len(path) + len(body)) },
	})
	if err != nil {
		panic(err)
	}
	pages.Set("/a", make([]byte, 400))
	pages.Set("/b", make([]byte, 400))
	pages.Set("/c", make([]byte, 400)) // evicts /a, the least recently used
	pages.Set("/huge", make([]byte, 2048))
	fmt.Println(pages.Has("/a"), pages.Has("/c"), pages.Has("/huge"), pages.Cost())
	// Output: false true false 804
}

// Stats counts hits and misses for a hit ratio.
func ExampleCache_Stats() {
	prices, _ := memo.New(memo.Config[string, int]{
		Capacity: 100,
		Loader: func(_ context.Context, skus []string) (map[string]int, error) {
			m := make(map[string]int, len(skus))
			for _, sku := range skus {
				m[sku] = 1999
			}
			return m, nil
		},
	})
	ctx := context.Background()
	for _, sku := range []string{"tea", "tea", "tea", "cup"} {
		prices.Get(ctx, sku)
	}
	st := prices.Stats()
	fmt.Printf("hits %d, misses %d, loads %d, ratio %.2f\n",
		st.Hits, st.Misses, st.LoadSuccesses, float64(st.Hits)/float64(st.Hits+st.Misses))
	// Output: hits 2, misses 2, loads 2, ratio 0.50
}

func ExampleCache_Invalidate() {
	ctx := context.Background()
	var bus memotest.Bus
	var remote memotest.Remote
	source := "Alice"
	replica := func() *memo.Cache[string, string] {
		c, err := memo.New(memo.Config[string, string]{
			Capacity: 100, TTL: time.Minute,
			Distributed: &memo.DistributedConfig[string, string]{
				Remote:      &remote,
				Broadcaster: bus.NewBroadcaster(),
				Codec: memo.Codec[string, string]{
					Key:    func(k string) string { return k },
					Encode: func(v string) ([]byte, error) { return []byte(v), nil },
					Decode: func(b []byte) (string, error) { return string(b), nil },
				},
			},
			Loader: func(context.Context, []string) (map[string]string, error) {
				return map[string]string{"customer": source}, nil
			},
		})
		if err != nil {
			panic(err)
		}
		return c
	}
	a, b := replica(), replica()
	defer a.Close()
	defer b.Close()
	a.Get(ctx, "customer")
	fmt.Println(b.Get(ctx, "customer"))
	fmt.Println(b.Stats().RemoteHits)
	source = "Ada"
	if err := a.Invalidate(ctx, "customer"); err != nil {
		panic(err)
	}
	fmt.Println(b.Get(ctx, "customer"))
	// Output:
	// Alice true <nil>
	// 1
	// Ada true <nil>
}
