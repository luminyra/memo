package memotest

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/memo"
)

type heldWrite struct {
	Remote
	started, release chan struct{}
}

func (r *heldWrite) Set(ctx context.Context, entries []memo.RemoteEntry, ttl time.Duration) error {
	select {
	case <-r.started:
	default:
		close(r.started)
		<-r.release
	}
	return r.Remote.Set(ctx, entries, ttl)
}

type delayed struct {
	*Broadcaster
	deliver func()
}

func (d *delayed) Publish(ctx context.Context, names []string) error {
	if d.deliver == nil {
		d.deliver = func() { d.Broadcaster.Publish(ctx, names) }
		return nil
	}
	return d.Broadcaster.Publish(ctx, names)
}

func TestLateWrite(t *testing.T) {
	for _, mode := range []string{"default", "origin", "peer", "timeout", "closed"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var bus Bus
				r := &heldWrite{started: make(chan struct{}), release: make(chan struct{})}
				source := byte(1)
				makeReplica := func(bus memo.Broadcaster, enabled bool) *memo.Cache[string, byte] {
					cfg := memo.Config[string, byte]{Capacity: 2, TTL: time.Minute,
						Distributed: &memo.DistributedConfig[string, byte]{Remote: r, Broadcaster: bus,
							Codec: memo.Codec[string, byte]{Key: func(k string) string { return k }, Encode: func(v byte) ([]byte, error) { return []byte{v}, nil }, Decode: func(b []byte) (byte, error) { return b[0], nil }}},
						Loader: func(context.Context, []string) (map[string]byte, error) { return map[string]byte{"k": source}, nil }}
					if !enabled {
						cfg.Distributed.InvalidateRedelay = -1
					}
					c, err := memo.New(cfg)
					if err != nil {
						t.Fatal(err)
					}
					return c
				}
				sender := &delayed{Broadcaster: bus.NewBroadcaster()}
				a := makeReplica(sender, mode != "peer")
				b := makeReplica(bus.NewBroadcaster(), mode == "peer" || mode == "default")
				defer a.Close()
				defer b.Close()
				done := make(chan struct{})
				go func() { defer close(done); b.Get(t.Context(), "k") }()
				<-r.started
				source = 2
				if err := a.Invalidate(t.Context(), "k"); err != nil {
					t.Fatal(err)
				}
				if mode == "timeout" {
					time.Sleep(110 * time.Millisecond)
				}
				close(r.release)
				<-done
				synctest.Wait()
				if v, _, _ := a.Get(t.Context(), "k"); v != 1 {
					t.Fatal("did not simulate stale L2 refill")
				}
				sender.deliver()
				if mode == "closed" {
					a.Close()
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if mode == "closed" {
					if !a.Has("k") {
						t.Fatal("cleanup survived Close")
					}
					return
				}
				if mode == "peer" {
					a.Delete("k")
				} else if a.Stats().InvalidationsSent != 2 || b.Stats().InvalidationsReceived != 2 {
					t.Fatalf("expected both invalidations, sent %d and received %d", a.Stats().InvalidationsSent, b.Stats().InvalidationsReceived)
				}
				for _, c := range []*memo.Cache[string, byte]{a, b} {
					if v, ok, err := c.Get(t.Context(), "k"); err != nil || !ok || v != 2 {
						t.Fatal(v, ok, err)
					}
				}
			})
		})
	}
}
