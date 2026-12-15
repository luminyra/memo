package redis

import (
	"github.com/luminyra/memo"
	redis "github.com/redis/go-redis/v9"
	"testing"
)

type fake struct{ redis.UniversalClient }

func TestSlot(t *testing.T) {
	ctx := t.Context()
	if _, err := NewRemote(nil, RemoteConfig{}); err == nil {
		t.Fatal("empty config")
	}
	if _, err := NewBroadcaster(nil, BroadcasterConfig{}); err == nil {
		t.Fatal("empty config")
	}
	r, err := NewRemote(fake{}, RemoteConfig{Name: "n", Prefix: "custom:"})
	if err != nil || r.names([]string{"{x}"})[0] != "custom:{n}:{x}" {
		t.Fatal(err)
	}
	if _, err := r.Get(ctx, nil); err != nil || r.Delete(ctx, nil) != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: "localhost:0"})
	client.Close()
	r, _ = NewRemote(client, RemoteConfig{Name: "x"})
	if _, err := r.Get(ctx, []string{"k"}); err == nil {
		t.Fatal("closed")
	}
	if err := r.Set(ctx, []memo.RemoteEntry{{Key: "k"}}, 0); err == nil {
		t.Fatal("closed")
	}
}

func TestRejectInvalidUTF8(t *testing.T) {
	if err := new(Broadcaster).Publish(t.Context(), []string{"ok", "\xff"}); err == nil {
		t.Fatal("lossy key encoding")
	}
}
