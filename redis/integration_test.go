//go:build integration

package redis

import (
	"context"
	"errors"
	"github.com/luminyra/memo"
	"os"
	"sync/atomic"
	"testing"
	"time"

	redis "github.com/redis/go-redis/v9"
)

func TestIntegration(t *testing.T) {
	ctx := t.Context()
	client := redis.NewClient(&redis.Options{Addr: os.Getenv("MEMO_ADDR"), MaxRetries: -1})
	defer client.Close()
	eventually(t, func() bool { return client.Ping(ctx).Err() == nil })
	remote, err := NewRemote(client, RemoteConfig{Name: "test"})
	check(t, err)
	b, err := NewBroadcaster(client, BroadcasterConfig{Name: "test"})
	check(t, err)
	other, err := NewBroadcaster(client, BroadcasterConfig{Name: "test"})
	check(t, err)

	check(t, remote.Set(ctx, []memo.RemoteEntry{{Key: "", Missing: true}, {Key: "a", Value: []byte{1, 0}}}, time.Second))
	check(t, client.Set(ctx, remote.prefix+"bad", "bad", 0).Err())
	entries, err := remote.Get(ctx, []string{"", "a", "absent", "bad"})
	if entries["a"].RemainingTTL <= 0 || client.Exists(ctx, remote.prefix+"bad").Val() != 0 {
		t.Fatal(entries)
	}
	check(t, err)
	if len(entries) != 2 || !entries[""].Missing || string(entries["a"].Value) != "\x01\x00" {
		t.Fatal(entries)
	}
	check(t, remote.Delete(ctx, []string{""}))
	entries, err = remote.Get(ctx, []string{""})
	check(t, err)
	if len(entries) != 0 {
		t.Fatal(entries)
	}
	eventually(t, func() bool { got, err := remote.Get(ctx, []string{"a"}); return err == nil && len(got) == 0 })
	var source atomic.Int32
	source.Store(1)
	replica := func(bus memo.Broadcaster) *memo.Cache[string, byte] {
		c, err := memo.New(memo.Config[string, byte]{Capacity: 10, TTL: time.Minute,
			Distributed: &memo.DistributedConfig[string, byte]{Remote: remote, Broadcaster: bus, Codec: memo.Codec[string, byte]{
				Key: func(k string) string { return k }, Encode: func(v byte) ([]byte, error) { return []byte{v}, nil }, Decode: func(b []byte) (byte, error) { return b[0], nil }}},
			Loader: func(context.Context, []string) (map[string]byte, error) {
				return map[string]byte{"k": byte(source.Load())}, nil
			}})
		check(t, err)
		t.Cleanup(func() { c.Close() })
		return c
	}
	a := replica(b)
	peer := replica(other)
	read := func(c *memo.Cache[string, byte], want byte) {
		t.Helper()
		v, ok, err := c.Get(ctx, "k")
		if err != nil || !ok || v != want {
			t.Fatal(v, ok, err, c.Stats())
		}
	}
	read(a, 1)
	read(peer, 1)
	if peer.Stats().RemoteHits != 1 {
		t.Fatal(peer.Stats())
	}
	source.Store(2)
	check(t, a.Invalidate(ctx, "k"))
	// Wait for both passes before testing a cold refill. The second pass
	// can evict a value that was loaded just after the first notification.
	eventually(t, func() bool {
		return a.Stats().InvalidationsSent == 2 && peer.Stats().InvalidationsReceived == 2 && !peer.Has("k")
	})
	read(peer, 2)
	if a.Stats().InvalidationsReceived != 0 {
		t.Fatal("self delivery")
	}
	check(t, peer.Close())
	peer = replica(other)
	read(peer, 2)
	if peer.Stats().RemoteHits != 1 {
		t.Fatal("cold start hit source")
	}

	check(t, client.Publish(ctx, b.channel, "bad").Err())
	eventually(t, func() bool { return !peer.Has("k") })
	read(peer, 2)
	check(t, client.Do(ctx, "CLIENT", "KILL", "TYPE", "pubsub").Err())
	eventually(t, func() bool { return !peer.Has("k") })
	check(t, client.Close())
	if _, err := b.Subscribe(nil, nil); err == nil {
		t.Fatal("closed client")
	}

	source.Store(3)
	read(peer, 3)
	if peer.Stats().RemoteErrors == 0 {
		t.Fatal("expected offline fallback")
	}
}
func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func eventually(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timeout")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// failDel makes every DEL fail, to check that Get keeps its hits when the
// cleanup of corrupt entries fails.
type failDel struct{}

func (failDel) DialHook(next redis.DialHook) redis.DialHook { return next }
func (failDel) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "del" {
			cmd.SetErr(errors.New("del refused"))
			return cmd.Err()
		}
		return next(ctx, cmd)
	}
}
func (failDel) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestIntegrationGetKeepsHitsWhenCleanupFails(t *testing.T) {
	ctx := t.Context()
	client := redis.NewClient(&redis.Options{Addr: os.Getenv("MEMO_ADDR"), MaxRetries: -1})
	defer client.Close()
	eventually(t, func() bool { return client.Ping(ctx).Err() == nil })
	remote, err := NewRemote(client, RemoteConfig{Name: "cleanup"})
	check(t, err)
	check(t, remote.Set(ctx, []memo.RemoteEntry{{Key: "good", Value: []byte("v")}}, time.Minute))
	check(t, client.Set(ctx, remote.prefix+"corrupt", "bad", time.Minute).Err())
	client.AddHook(failDel{})
	entries, err := remote.Get(ctx, []string{"good", "corrupt"})
	check(t, err)
	if len(entries) != 1 || string(entries["good"].Value) != "v" {
		t.Fatal(entries)
	}
}
