package memo

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fail := errors.New("down")
		ctx := context.Background()
		c := mustNew(t, Config[int, int]{
			Capacity: 2,
			TTL:      time.Minute,
			Loader: func(_ context.Context, keys []int) (map[int]int, error) {
				time.Sleep(10 * time.Millisecond)
				if keys[0] < 0 {
					return nil, fail
				}
				return map[int]int{keys[0]: keys[0] * 10}, nil
			},
		})
		if _, _, err := c.Get(ctx, 1); err != nil { // miss, load
			t.Fatal(err)
		}
		c.Get(ctx, 1)  // hit
		c.Peek(1)      // not counted
		c.Get(ctx, -1) // miss, failed load
		c.Set(2, 2)
		c.Set(3, 3) // evicts 1
		time.Sleep(2 * time.Minute)
		c.Get(ctx, 3) // expired: miss, expiration, load
		c.Purge()

		got := c.Stats()
		want := Stats{Hits: 1, Misses: 3, LoadSuccesses: 2, LoadFailures: 1, LoadTime: 30 * time.Millisecond, Evictions: 1, Expirations: 1}
		if got != want {
			t.Fatalf("Stats() = %+v, want %+v", got, want)
		}
	})
}

func TestStatsGetManyAndShards(t *testing.T) {
	ctx := context.Background()
	c := mustNew(t, Config[int, int]{
		Capacity: 64,
		Shards:   4,
		Loader: func(_ context.Context, keys []int) (map[int]int, error) {
			m := make(map[int]int, len(keys))
			for _, k := range keys {
				m[k] = k
			}
			return m, nil
		},
	})
	keys := []int{1, 2, 3, 4, 5, 6, 7, 8}
	if _, err := c.GetMany(ctx, keys); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetMany(ctx, keys); err != nil {
		t.Fatal(err)
	}
	st := c.Stats()
	if st.Hits != 8 || st.Misses != 8 || st.LoadSuccesses != 1 {
		t.Fatalf("Stats() = %+v, want 8 hits, 8 misses and one load", st)
	}
}
