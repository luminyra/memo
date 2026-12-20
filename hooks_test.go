package memo_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
)

// A Weigher panic on the loading goroutine fails the load for its waiters
// instead of ending the program, and leaves no call in flight.
func TestWeigherPanicFailsLoad(t *testing.T) {
	loads := 0
	c := replica(t, config{Capacity: 10, MaxCost: 100,
		Weigher: func(k string, _ int) int64 {
			if k == "bad" {
				panic("weigh")
			}
			return 1
		},
		Loader: func(_ context.Context, keys []string) (map[string]int, error) {
			loads++
			out := map[string]int{}
			for _, k := range keys {
				out[k] = 1
			}
			return out, nil
		}})
	for range 2 {
		func() {
			defer func() {
				if _, ok := recover().(conc.Panic); !ok {
					t.Fatal("Get did not re-panic with conc.Panic")
				}
			}()
			c.Get(t.Context(), "bad")
		}()
	}
	if loads != 2 || c.Len() != 0 {
		t.Fatalf("loads = %d, len = %d", loads, c.Len())
	}
	if v, ok, err := c.Get(t.Context(), "good"); v != 1 || !ok || err != nil {
		t.Fatal(v, ok, err)
	}
}

// A Weigher panic during a background reload, which nobody waits for, goes
// to OnLoadError rather than crashing the process.
func TestWeigherPanicInBackgroundReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reported := make(chan error, 1)
		var weighs atomic.Int32
		c := replica(t, config{Capacity: 10, MaxCost: 100, TTL: time.Minute, StaleWhileRevalidate: time.Hour,
			Weigher: func(string, int) int64 {
				if weighs.Add(1) > 1 {
					panic("weigh")
				}
				return 1
			},
			OnLoadError: func(_ []string, err error) { reported <- err },
			Loader: func(context.Context, []string) (map[string]int, error) {
				return map[string]int{"k": 1}, nil
			}})
		if v, _, err := c.Get(t.Context(), "k"); v != 1 || err != nil {
			t.Fatal(v, err)
		}
		time.Sleep(2 * time.Minute)
		if v, _, err := c.Get(t.Context(), "k"); v != 1 || err != nil {
			t.Fatal(v, err)
		}
		if _, ok := errors.AsType[conc.Panic](<-reported); !ok {
			t.Fatal("OnLoadError did not get the Weigher panic")
		}
	})
}

// Panicking OnLoadError and OnError hooks are logged, not raised on the
// loading goroutine.
func TestHookPanicsAreContained(t *testing.T) {
	failed := errors.New("source down")
	c := replica(t, config{Capacity: 10,
		OnLoadError: func([]string, error) { panic("hook") },
		Loader:      func(context.Context, []string) (map[string]int, error) { return nil, failed }})
	if _, _, err := c.Get(t.Context(), "k"); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	cfg := shared(broken{}, map[string]int{"k": 1})
	cfg.Distributed.InvalidateRedelay = -1
	cfg.Distributed.OnError = func(string, []string, error) { panic("hook") }
	d := replica(t, cfg)
	if v, _, err := d.Get(t.Context(), "k"); v != 1 || err != nil {
		t.Fatal(v, err)
	}
	if err := d.Invalidate(t.Context(), "k"); !errors.Is(err, offline) {
		t.Fatal(err)
	}
}

// Invalidate reports every key the Codec cannot name, not only the last one.
func TestInvalidateJoinsKeyErrors(t *testing.T) {
	cfg := shared(broken{}, map[string]int{})
	cfg.Distributed.InvalidateRedelay = -1
	cfg.Distributed.Codec.Key = func(k string) string { panic("bad key " + k) }
	err := replica(t, cfg).Invalidate(t.Context(), "first", "second")
	if err == nil || !strings.Contains(err.Error(), "bad key first") || !strings.Contains(err.Error(), "bad key second") {
		t.Fatal(err)
	}
}
