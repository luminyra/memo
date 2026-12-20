package nats

import (
	"context"
	"errors"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"strings"
	"testing"
)

func TestKeysAndLimits(t *testing.T) {
	long := strings.Repeat("a", 192)
	if encode("a b") != "YSBi" || len(encode(long)) != 66 || !strings.HasPrefix(encode(long), "h.") || encode(long) == encode(strings.Repeat("b", 192)) {
		t.Fatal("key encoding")
	}
	if _, err := NewRemote(t.Context(), nil, RemoteConfig{}); err == nil {
		t.Fatal("empty bucket")
	}
	if _, err := NewBroadcaster(nil, BroadcasterConfig{}); err == nil {
		t.Fatal("empty config")
	}
	b := new(Broadcaster)
	if err := b.split(t.Context(), []string{"a", "b"}, 1); !errors.Is(err, nats.ErrMaxPayload) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := b.split(ctx, nil, 0); err == nil {
		t.Fatal("cancel")
	}
}

type fakeJS struct {
	jetstream.JetStream
	spec jetstream.KeyValueConfig
}

func (f *fakeJS) KeyValue(context.Context, string) (jetstream.KeyValue, error) {
	return nil, jetstream.ErrBucketNotFound
}
func (f *fakeJS) CreateKeyValue(_ context.Context, c jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	if c.LimitMarkerTTL != 0 {
		return nil, jetstream.ErrLimitMarkerTTLNotSupported
	}
	f.spec = c
	return nil, jetstream.ErrBucketExists
}
func TestLegacy(t *testing.T) {
	f := new(fakeJS)
	_, err := NewRemote(t.Context(), f, RemoteConfig{Bucket: "test", Create: true})
	if !errors.Is(err, jetstream.ErrBucketNotFound) || f.spec.TTL == 0 || f.spec.History != 1 {
		t.Fatal(err, f.spec)
	}
}

func TestLazyStartup(t *testing.T) {
	nc, err := nats.Connect("nats://127.0.0.1:1", nats.RetryOnFailedConnect(true))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	b, _ := NewBroadcaster(nc, BroadcasterConfig{Name: "lazy"})
	stop, err := b.Subscribe(func([]string) {}, func() {})
	if err != nil {
		t.Fatal(err)
	}
	stop()
}

func TestRejectInvalidUTF8(t *testing.T) {
	if err := new(Broadcaster).Publish(t.Context(), []string{"ok", "\xff"}); err == nil {
		t.Fatal("lossy key encoding")
	}
}

func TestSlowConsumerResets(t *testing.T) {
	slow := make(chan nats.SubStatus, 1)
	slow <- nats.SubscriptionSlowConsumer
	close(slow)
	resets := 0
	monitor(nil, slow, func() { resets++ })
	if resets != 1 {
		t.Fatal(resets)
	}
}
