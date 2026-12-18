package memo_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/memo"
	"github.com/luminyra/memo/memotest"
)

type config = memo.Config[string, int]

func shared(r memo.Remote, db map[string]int) config {
	return config{Capacity: 10, TTL: time.Minute, Distributed: &memo.DistributedConfig[string, int]{Remote: r, Codec: memo.Codec[string, int]{
		Key:    func(k string) string { return k },
		Encode: func(v int) ([]byte, error) { return []byte(strconv.Itoa(v)), nil },
		Decode: func(b []byte) (int, error) { return strconv.Atoi(string(b)) },
	}}, Loader: func(_ context.Context, keys []string) (map[string]int, error) {
		out := map[string]int{}
		for _, k := range keys {
			if v, ok := db[k]; ok {
				out[k] = v
			}
		}
		return out, nil
	}}
}
func replica(t *testing.T, cfg config) *memo.Cache[string, int] {
	t.Helper()
	c, err := memo.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c
}
func TestReplicas(t *testing.T) {
	ctx := t.Context()
	var bus memotest.Bus
	db := map[string]int{"a": 1, "b": 2}
	cfg := shared(new(memotest.Remote), db)
	cfg.CacheMissing = true
	cfg.Distributed.InvalidateRedelay = -1 // This test counts only the initial notification.
	cfg.Distributed.Broadcaster = bus.NewBroadcaster()
	a := replica(t, cfg)
	a.GetMany(ctx, []string{"a", "missing"})
	peer := bus.NewBroadcaster()
	cfg.Distributed.Broadcaster = peer
	load := cfg.Loader
	cfg.Loader = func(ctx context.Context, keys []string) (map[string]int, error) {
		if !slices.Equal(keys, []string{"b"}) && !slices.Equal(keys, []string{"a"}) {
			t.Errorf("loader keys %v", keys)
		}
		return load(ctx, keys)
	}
	b := replica(t, cfg)
	got, err := b.GetMany(ctx, []string{"a", "missing", "b"})
	if err != nil || !maps.Equal(got, db) || b.Stats().RemoteHits != 2 || b.Stats().LoadSuccesses != 1 {
		t.Fatal(got, err, b.Stats())
	}
	db["a"] = 3
	if err := a.Invalidate(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if v, _, err := b.Get(ctx, "a"); err != nil || v != 3 || a.Stats().InvalidationsSent != 1 || b.Stats().InvalidationsReceived != 1 {
		t.Fatal(v, err, b.Stats())
	}
	peer.Reconnect()
	if b.Len() != 0 {
		t.Fatal("reset")
	}
	cfg.CacheMissing = false
	cfg.Loader = load
	cfg.Distributed.Broadcaster = nil
	db["missing"] = 9
	if v, _, _ := replica(t, cfg).Get(ctx, "missing"); v != 9 {
		t.Fatal(v)
	}
}

func TestInvalidateRedelay(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		timeout, delay, want time.Duration
	}{
		{"default", 0, 0, 200 * time.Millisecond},
		{"twice timeout", 40 * time.Millisecond, 0, 80 * time.Millisecond},
		{"custom", 40 * time.Millisecond, 15 * time.Millisecond, 15 * time.Millisecond},
		{"disabled", 0, -time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				r := new(memotest.Remote)
				cfg := shared(r, nil)
				cfg.Distributed.Timeout, cfg.Distributed.InvalidateRedelay = tc.timeout, tc.delay
				c := replica(t, cfg)
				if err := c.Invalidate(ctx, "k"); err != nil {
					t.Fatal(err)
				}
				// Simulate a write that arrived just after the first delete.
				if err := r.Set(ctx, []memo.RemoteEntry{{Key: "k"}}, 0); err != nil {
					t.Fatal(err)
				}
				check := func(want int) {
					t.Helper()
					synctest.Wait()
					entries, err := r.Get(ctx, []string{"k"})
					if err != nil || len(entries) != want {
						t.Fatalf("remote entries = %v, %v, want %d", entries, err, want)
					}
				}
				if tc.want == 0 {
					time.Sleep(time.Second)
					check(1)
					return
				}
				time.Sleep(tc.want - time.Nanosecond)
				check(1)
				time.Sleep(time.Nanosecond)
				check(0)
			})
		})
	}
}

func TestBroadcastOnlyInvalidatesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var bus memotest.Bus
		cfg := shared(nil, nil)
		cfg.Distributed.Broadcaster = bus.NewBroadcaster()
		c := replica(t, cfg)
		if err := c.Invalidate(t.Context(), "k"); err != nil {
			t.Fatal(err)
		}
		c.Set("k", 1)
		time.Sleep(time.Second)
		synctest.Wait()
		if !c.Has("k") || c.Stats().InvalidationsSent != 1 {
			t.Fatal("broadcast-only cache repeated an invalidation")
		}
	})
}

func TestInvalidateDuringLoad(t *testing.T) {
	var bus memotest.Bus
	other := bus.NewBroadcaster()
	r := new(memotest.Remote)
	cfg := shared(r, nil)
	cfg.Distributed.Broadcaster = bus.NewBroadcaster()
	cfg.Loader = func(ctx context.Context, keys []string) (map[string]int, error) {
		other.Publish(ctx, keys)
		return map[string]int{"k": 1}, nil
	}
	c := replica(t, cfg)
	v, _, err := c.Get(t.Context(), "k")
	entries, _ := r.Get(t.Context(), []string{"k"})
	if err != nil || v != 1 || c.Len() != 0 || len(entries) != 0 {
		t.Fatal(v, err, entries)
	}
}

var offline = errors.New("offline")

type broken struct{ gate chan struct{} }

func (b broken) Get(ctx context.Context, _ []string) (map[string]memo.RemoteEntry, error) {
	if b.gate != nil {
		<-b.gate
	}
	return nil, offline
}
func (broken) Set(context.Context, []memo.RemoteEntry, time.Duration) error { return offline }
func (broken) Delete(context.Context, []string) error                       { return offline }
func (broken) Publish(context.Context, []string) error                      { return offline }
func (broken) Subscribe(func([]string), func()) (func() error, error) {
	return func() error { return nil }, nil
}

func TestRemoteFailure(t *testing.T) {
	for _, gate := range []chan struct{}{nil, make(chan struct{})} {
		cfg := shared(broken{gate}, map[string]int{"k": 1})
		cfg.Distributed.Broadcaster = broken{}
		cfg.Distributed.Timeout = 10 * time.Millisecond
		cfg.Distributed.InvalidateRedelay = -1 // Count only synchronous failures.
		var ops []string
		cfg.Distributed.OnError = func(op string, _ []string, err error) {
			ops = append(ops, op)
			if gate != nil && op == "get" && !errors.Is(err, context.DeadlineExceeded) {
				t.Error(err)
			}
		}
		c := replica(t, cfg)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		v, _, err := c.Get(ctx, "k")
		cancel()
		if gate != nil {
			close(gate)
		}
		if v != 1 || err != nil {
			t.Fatal(v, err)
		}
		err = c.Invalidate(t.Context(), "k")
		if !errors.Is(err, offline) || c.Len() != 0 || c.Stats().RemoteErrors != 4 || !slices.Equal(ops, []string{"get", "set", "delete", "publish"}) {
			t.Fatal(ops, err)
		}
	}
}

func TestBadSharedValue(t *testing.T) {
	r := new(memotest.Remote)
	r.Set(t.Context(), []memo.RemoteEntry{{Key: "k", Value: []byte("bad")}}, 0)
	cfg := shared(r, map[string]int{"k": 7})
	cfg.Distributed.Codec.Encode = func(int) ([]byte, error) { return nil, offline }
	var ops []string
	cfg.Distributed.OnError = func(op string, keys []string, err error) { ops = append(ops, op) }
	c := replica(t, cfg)
	v, _, err := c.Get(t.Context(), "k")
	got, _ := r.Get(t.Context(), []string{"k"})
	if err != nil || v != 7 || len(got) != 0 || !slices.Equal(ops, []string{"get", "set"}) {
		t.Fatal(v, err, got, ops)
	}
}
func TestDistributedValidation(t *testing.T) {
	type dist = memo.DistributedConfig[string, int]
	key := memo.Codec[string, int]{Key: func(k string) string { return k }}
	for name, d := range map[string]*dist{
		"remote without loader or codec": {Remote: broken{}},
		"broadcaster without key codec":  {Broadcaster: broken{}},
		"neither remote nor broadcaster": {Codec: key},
		"remote TTL below TTL":           {Broadcaster: broken{}, Codec: key, RemoteTTL: time.Second},
		"negative timeout":               {Broadcaster: broken{}, Codec: key, Timeout: -1},
	} {
		if _, err := memo.New(config{Capacity: 1, TTL: time.Minute, Distributed: d}); err == nil {
			t.Errorf("%s: accepted invalid config", name)
		}
	}
}

func TestDistributedConfigIsCopied(t *testing.T) {
	// New keeps its own copy: changing the caller's struct afterwards, or
	// creating another cache from it, does not affect the first cache.
	cfg := shared(new(memotest.Remote), map[string]int{"k": 1})
	var ops []string
	cfg.Distributed.OnError = func(op string, _ []string, _ error) { ops = append(ops, op) }
	c := replica(t, cfg)
	cfg.Distributed.Remote = broken{}
	cfg.Distributed.OnError = nil
	if v, ok, err := c.Get(t.Context(), "k"); v != 1 || !ok || err != nil || len(ops) != 0 {
		t.Fatalf("Get = %v, %v, %v with remote errors %v", v, ok, err, ops)
	}
	if c.Stats().RemoteErrors != 0 {
		t.Fatalf("remote errors = %d", c.Stats().RemoteErrors)
	}
}

type panicking struct{ memotest.Remote }

func (p *panicking) Get(context.Context, []string) (map[string]memo.RemoteEntry, error) { panic("get") }
func (p *panicking) Set(context.Context, []memo.RemoteEntry, time.Duration) error       { panic("set") }
func (p *panicking) Delete(context.Context, []string) error                             { panic("delete") }

func TestAdapterPanics(t *testing.T) {
	cfg := shared(new(panicking), map[string]int{"k": 7})
	cfg.Distributed.InvalidateRedelay = -1 // Count only synchronous failures.
	var panics []string
	cfg.Distributed.OnError = func(op string, _ []string, err error) {
		if p, ok := errors.AsType[*conc.Panic](err); ok && strings.HasPrefix(err.Error(), "conc: task panicked: "+op) {
			panics = append(panics, fmt.Sprint(p.Value))
		}
	}
	c := replica(t, cfg)
	if v, _, err := c.Get(t.Context(), "k"); err != nil || v != 7 {
		t.Fatal(v, err)
	}
	if c.Invalidate(t.Context(), "k") == nil || c.Stats().RemoteErrors != 3 {
		t.Fatal(c.Stats())
	}
	if !slices.Equal(panics, []string{"get", "set", "delete"}) {
		t.Fatalf("OnError saw panics %v, want *conc.Panic for get, set, delete", panics)
	}
	cfg.Distributed.OnError = nil
	cfg.Distributed.Codec.Key = func(string) string { panic("key") }
	c = replica(t, cfg)
	c.Set("k", 1)
	if v, _, _ := c.Get(t.Context(), "k"); v != 7 || c.Invalidate(t.Context(), "k") == nil {
		t.Fatal(v)
	}
	r := new(memotest.Remote)
	r.Set(t.Context(), []memo.RemoteEntry{{Key: "k"}}, 0)
	cfg = shared(r, map[string]int{"k": 7})
	cfg.Distributed.Codec.Encode = func(int) ([]byte, error) { panic("encode") }
	cfg.Distributed.Codec.Decode = func([]byte) (int, error) { panic("decode") }
	c = replica(t, cfg)
	if v, _, _ := c.Get(t.Context(), "k"); v != 7 || c.Stats().RemoteErrors != 2 {
		t.Fatal(v, c.Stats())
	}
}

func TestReverseIndexOnEviction(t *testing.T) {
	var bus memotest.Bus
	cfg := shared(nil, nil)
	cfg.Distributed.Broadcaster = bus.NewBroadcaster()
	cfg.Capacity = 2
	count := 0
	cfg.Distributed.Codec.Key = func(k string) string { count++; return k }
	c := replica(t, cfg)
	for i := range 1000 {
		c.Set(strconv.Itoa(i), 1)
	}
	before := count
	bus.NewBroadcaster().Publish(t.Context(), []string{"1", "999"})
	if count != before || c.Has("999") || !c.Has("998") {
		t.Fatal(count, before)
	}
	c.Purge()
}

func BenchmarkReceive100K(b *testing.B) {
	var bus memotest.Bus
	cfg := shared(nil, nil)
	cfg.Capacity = 100000
	cfg.Distributed.Broadcaster = bus.NewBroadcaster()
	c, _ := memo.New(cfg)
	defer c.Close()
	for i := range cfg.Capacity {
		c.Set(strconv.Itoa(i), 1)
	}
	other := bus.NewBroadcaster()
	names := []string{"1"}
	for b.Loop() {
		other.Publish(b.Context(), names)
		c.Set("1", 1)
	}
}

type limitedTTL struct{ memotest.Remote }

func (*limitedTTL) ValidateTTL(time.Duration) error { return offline }
func TestSharedTTL(t *testing.T) {
	if _, err := memo.New(shared(new(limitedTTL), nil)); !errors.Is(err, offline) {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		r := new(memotest.Remote)
		r.Set(t.Context(), []memo.RemoteEntry{{Key: "k", Value: []byte("1")}}, time.Second)
		c, err := memo.New(shared(r, map[string]int{"k": 2}))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if v, _, _ := c.Get(t.Context(), "k"); v != 1 {
			t.Fatal(v)
		}
		time.Sleep(2 * time.Second)
		if v, _, _ := c.Get(t.Context(), "k"); v != 2 {
			t.Fatal(v)
		}
	})
}
