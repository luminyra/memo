package memo

import (
	"context"
	"math/rand/v2"
	"testing"
)

func byteLen(_ string, v []byte) int64 { return int64(len(v)) }

func TestCostConfigValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config[string, []byte]
	}{
		{name: "max cost without weigher", cfg: Config[string, []byte]{MaxCost: 10}},
		{name: "negative max cost", cfg: Config[string, []byte]{Capacity: 1, MaxCost: -1, Weigher: byteLen}},
		{name: "negative capacity with max cost", cfg: Config[string, []byte]{Capacity: -1, MaxCost: 10, Weigher: byteLen}},
		{name: "no bound", cfg: Config[string, []byte]{Weigher: byteLen}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := New(tt.cfg); err == nil {
				t.Error("New accepted an invalid config")
			}
		})
	}
}

func TestMaxCostEvictsByPolicy(t *testing.T) {
	tests := []struct {
		policy  Policy
		evicted []string
	}{
		{LRU, []string{"b", "c"}},  // a was read after b and c were written
		{FIFO, []string{"a", "b"}}, // reads do not matter
		{LFU, []string{"b", "c"}},  // a was read, so b and c are used least
	}
	for _, tt := range tests {
		t.Run(tt.policy.String(), func(t *testing.T) {
			// No entry limit: only the 10-byte budget bounds the cache.
			c := mustNew(t, Config[string, []byte]{MaxCost: 10, Weigher: byteLen, Policy: tt.policy})
			c.Set("a", make([]byte, 3))
			c.Set("b", make([]byte, 3))
			c.Set("c", make([]byte, 3))
			c.Get(t.Context(), "a")
			if c.Cost() != 9 || c.Len() != 3 {
				t.Fatalf("cost %d len %d, want 9 and 3", c.Cost(), c.Len())
			}
			c.Set("d", make([]byte, 6)) // needs two evictions to fit
			for _, k := range tt.evicted {
				if c.Has(k) {
					t.Errorf("%s was not evicted", k)
				}
			}
			if !c.Has("d") || c.Cost() != 9 || c.Len() != 2 {
				t.Fatalf("after eviction: has(d)=%t cost %d len %d", c.Has("d"), c.Cost(), c.Len())
			}
		})
	}
}

func TestMaxCostGrowingOverwriteKeepsTheKey(t *testing.T) {
	for _, policy := range []Policy{LRU, LFU, FIFO} {
		t.Run(policy.String(), func(t *testing.T) {
			c := mustNew(t, Config[string, []byte]{Capacity: 10, MaxCost: 10, Weigher: byteLen, Policy: policy})
			// a is the next victim under every policy: oldest, least
			// recently and least often used.
			c.Set("a", make([]byte, 2))
			c.Set("b", make([]byte, 2))
			c.Set("c", make([]byte, 2))
			for range 2 {
				c.Get(t.Context(), "b")
				c.Get(t.Context(), "c")
			}
			c.Set("a", make([]byte, 7)) // must evict others, never itself
			if v, ok := c.Peek("a"); !ok || len(v) != 7 {
				t.Fatal("the overwritten entry was evicted")
			}
			if c.Cost() > 10 {
				t.Fatalf("cost %d exceeds the budget", c.Cost())
			}
			c.Set("a", make([]byte, 1)) // shrinking evicts nothing
			if !c.Has("a") || c.Cost() != 3 {
				t.Fatal("shrinking an entry lost it")
			}
		})
	}
}

func TestMaxCostOversizeEntryIsNotCached(t *testing.T) {
	loads := 0
	c := mustNew(t, Config[string, []byte]{
		Capacity: 10, MaxCost: 8, Weigher: byteLen,
		Loader: func(_ context.Context, keys []string) (map[string][]byte, error) {
			loads++
			return map[string][]byte{keys[0]: make([]byte, 9)}, nil
		},
	})
	c.Set("small", make([]byte, 4))
	c.Set("big", make([]byte, 2))
	c.Set("big", make([]byte, 9)) // too heavy: removes the old entry, evicts nothing
	if c.Has("big") || !c.Has("small") || c.Cost() != 4 {
		t.Fatalf("has(big)=%t has(small)=%t cost %d", c.Has("big"), c.Has("small"), c.Cost())
	}
	for range 2 {
		v, found, err := c.Get(t.Context(), "loaded")
		if err != nil || !found || len(v) != 9 {
			t.Fatalf("Get = %d bytes, %t, %v", len(v), found, err)
		}
	}
	if loads != 2 || c.Has("loaded") {
		t.Fatalf("an oversize loaded value was cached: %d loads", loads)
	}
}

func TestWeigherEdges(t *testing.T) {
	c := mustNew(t, Config[string, int]{
		Capacity: 10, CacheMissing: true,
		Weigher: func(k string, v int) int64 { return int64(len(k) + v) },
		Loader:  func(context.Context, []string) (map[string]int, error) { return nil, nil },
	})
	c.Set("neg", -100) // negative cost counts as zero
	if c.Cost() != 0 {
		t.Fatalf("cost %d, want 0", c.Cost())
	}
	c.Get(t.Context(), "gone") // cached as missing, weighed with the zero value
	if c.Cost() != 4 {
		t.Fatalf("cost %d, want 4 for the missing key", c.Cost())
	}
	c.Purge()
	if c.Cost() != 0 {
		t.Fatalf("cost %d after Purge", c.Cost())
	}
	plain := mustNew(t, Config[string, int]{Capacity: 1})
	plain.Set("a", 1)
	if plain.Cost() != 0 {
		t.Fatal("a cache without a Weigher reported a cost")
	}
}

func TestMaxCostIsSplitAcrossShards(t *testing.T) {
	c := mustNew(t, Config[int, []byte]{
		MaxCost: 10, Shards: 4, // 3 per shard, rounded up
		Weigher: func(_ int, v []byte) int64 { return int64(len(v)) },
	})
	for i := range 1000 {
		c.Set(i, make([]byte, 1))
	}
	if cost := c.Cost(); cost > 12 || cost != int64(c.Len()) {
		t.Fatalf("cost %d len %d, want at most 4 shards × 3", cost, c.Len())
	}
	c.Set(-1, make([]byte, 4)) // fits MaxCost but not one shard's part of it
	if c.Has(-1) {
		t.Fatal("an entry heavier than its shard's budget was cached")
	}
}

// The store keeps its cost sum, entry limit and cost bound under random
// writes, overwrites and deletions.
func TestStoreCostInvariants(t *testing.T) {
	for _, policy := range []Policy{LRU, LFU, FIFO} {
		t.Run(policy.String(), func(t *testing.T) {
			s := newStore[int, int](policy, 6, 20)
			rng := rand.New(rand.NewPCG(1, uint64(policy)))
			for range 20_000 {
				k := rng.IntN(12)
				switch rng.IntN(4) {
				case 0:
					s.remove(k)
				case 1:
					if i, ok := s.lookup(k); ok {
						s.touch(i)
					}
				default:
					cost := int64(rng.IntN(24))
					stored := s.put(k, k, 0, false, cost)
					if _, ok := s.lookup(k); ok != stored || stored != (cost <= 20) {
						t.Fatalf("put(%d, cost %d) stored=%t present=%t", k, cost, stored, ok)
					}
				}
				var sum int64
				for _, i := range s.index {
					sum += s.nodes[i].cost
				}
				if sum != s.cost || s.cost > s.maxCost || s.len() > s.capacity {
					t.Fatalf("cost %d (sum %d) len %d", s.cost, sum, s.len())
				}
			}
		})
	}
}

func BenchmarkGetHitWeighed(b *testing.B) {
	c, _ := New(Config[int, []byte]{MaxCost: 1 << 20, Weigher: func(_ int, v []byte) int64 { return int64(len(v)) }})
	for i := range 1024 {
		c.Set(i, make([]byte, 512))
	}
	ctx := b.Context()
	i := 0
	for b.Loop() {
		c.Get(ctx, i&1023)
		i++
	}
}

func BenchmarkSetWithCostEviction(b *testing.B) {
	values := [][]byte{make([]byte, 256), make([]byte, 1024), make([]byte, 4096)}
	for _, policy := range []Policy{LRU, LFU, FIFO} {
		b.Run(policy.String(), func(b *testing.B) {
			c, _ := New(Config[int, []byte]{MaxCost: 1 << 20, Policy: policy, Weigher: func(_ int, v []byte) int64 { return int64(len(v)) }})
			i := 0
			for b.Loop() {
				c.Set(i, values[i%3]) // past 1 MiB, each write evicts one to several entries
				i++
			}
		})
	}
}
