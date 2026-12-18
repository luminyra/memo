//go:build integration

package nats

import (
	"context"
	"github.com/luminyra/memo"
	"os"
	"sync/atomic"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIntegration(t *testing.T) {
	var nc *nats.Conn
	var err error
	var owner atomic.Bool
	eventually(t, func() bool {
		nc, err = nats.Connect("nats://"+os.Getenv("MEMO_ADDR"), nats.ReconnectWait(10*time.Millisecond), nats.ReconnectHandler(func(*nats.Conn) { owner.Store(true) }))
		return err == nil
	})
	defer nc.Close()
	js, err := jetstream.New(nc)
	check(t, err)
	ctx := t.Context()
	if _, err = NewRemote(ctx, js, RemoteConfig{Bucket: "test"}); err == nil {
		t.Fatal("missing bucket")
	}
	remote, err := NewRemote(ctx, js, RemoteConfig{Bucket: "test", Create: true})
	check(t, err)
	_, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "unsafe"})
	check(t, err)
	if _, err = NewRemote(ctx, js, RemoteConfig{Bucket: "unsafe"}); err == nil {
		t.Fatal("accepted unbounded bucket")
	}
	for _, spec := range []jetstream.KeyValueConfig{{Bucket: "history", History: 2, TTL: time.Minute}, {Bucket: "short", TTL: time.Second}} {
		_, err = js.CreateKeyValue(ctx, spec)
		check(t, err)
		if _, err = NewRemote(ctx, js, RemoteConfig{Bucket: spec.Bucket, RemoteTTL: time.Minute}); err == nil {
			t.Fatal("unsafe bucket", spec.Bucket)
		}
	}
	legacy, err := NewRemote(ctx, js, RemoteConfig{Bucket: "short"})
	check(t, err)
	if legacy.Set(ctx, nil, time.Minute) == nil {
		t.Fatal("accepted long TTL")
	}
	if !remote.perKey {
		t.Fatal("missing per-key TTL")
	}
	_, err = NewRemote(ctx, js, RemoteConfig{Bucket: "test"})
	check(t, err)
	b, err := NewBroadcaster(nc, BroadcasterConfig{Name: "test"})
	check(t, err)
	other, err := NewBroadcaster(nc, BroadcasterConfig{Name: "test"})
	check(t, err)

	check(t, remote.Set(ctx, []memo.RemoteEntry{{Key: "", Missing: true}, {Key: "a", Value: []byte{1, 0}}}, time.Second))
	entries, err := remote.Get(ctx, []string{"", "a", "absent"})
	check(t, err)
	if entries["a"].RemainingTTL <= 0 || len(entries) != 2 || !entries[""].Missing || string(entries["a"].Value) != "\x01\x00" {
		t.Fatal(entries)
	}
	check(t, remote.Delete(ctx, []string{""}))
	marker, err := remote.stream.GetLastMsgForSubject(ctx, remote.prefix+encode(""))
	check(t, err)
	if marker.Header.Get(jetstream.MsgTTLHeader) == "" {
		t.Fatal("immortal marker")
	}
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

	check(t, b.split(ctx, []string{"1", "2", "3", "4"}, int64(len(b.id)+21)))
	eventually(t, func() bool { return peer.Stats().InvalidationsReceived == 4 })
	check(t, nc.ForceReconnect())
	eventually(t, func() bool { return owner.Load() && !peer.Has("k") })
	nc.Close()
	if _, err := b.Subscribe(nil, nil); err == nil {
		t.Fatal("closed connection")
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
