# memo/nats

Core NATS broadcasts at most once on `<Prefix>.<Name>` (default prefix `memo.invalidate`). Each sender ignores its own random ID. Large batches split at MaxPayload. A single oversized key fails. Publish rejects invalid UTF-8 keys. Reconnects and slow-consumer notifications purge local state without replacing the owner's handler.

Use a dedicated JetStream KV bucket with History 1. Keys use unpadded base64url, `=` for the empty key and `h.` plus SHA-256 hex above 255 encoded bytes. Negative entries carry `Memo-Missing: 1`. Reads use up to 16 concurrent requests by default. Deletes purge history. Where supported, tombstones expire after one minute. Reads report the remaining lifetime to cap local freshness.

Creation enables per-key TTL on NATS 2.11+ with LimitMarkerTTL. Older servers fall back to the bucket MaxAge (RemoteConfig.MaxAge, default one minute). Pre-existing buckets without per-key TTL need a finite MaxAge. Set that lifetime to the intended `DistributedConfig.RemoteTTL` since all keys then share it. NewRemote checks History and rejects a fallback lifetime shorter than RemoteConfig.RemoteTTL. memo.New also checks the effective `DistributedConfig.RemoteTTL`.

Delivery is asynchronous. Keep finite TTLs to recover from message loss. Close caches before closing their shared client. Run `make check` for unit and Docker integration tests or `make integration` for the server suite.

## Two replicas

Run with a clean local JetStream-enabled NATS server. The atomic value stands in for a committed database row. With `Remote` in `Config.Distributed`, memo schedules a second delete and broadcast after twice `DistributedConfig.Timeout` (200 ms by default). Set `DistributedConfig.InvalidateRedelay` to a positive duration to change the delay or a negative duration to disable the second pass.

```go
package main

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/luminyra/memo"
	backend "github.com/luminyra/memo/nats"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	client, err := nats.Connect(nats.DefaultURL)
	check(err)
	defer client.Close()
	js, err := jetstream.New(client)
	check(err)
	shared, err := backend.NewRemote(ctx, js, backend.RemoteConfig{Bucket: "customers", Create: true})
	check(err)
	var source atomic.Value
	source.Store("Alice")
	replica := func() *memo.Cache[string, string] {
		bus, err := backend.NewBroadcaster(client, backend.BroadcasterConfig{Name: "customers"})
		check(err)
		c, err := memo.New(memo.Config[string, string]{
			Capacity: 100, TTL: time.Minute,
			Distributed: &memo.DistributedConfig[string, string]{
				Remote: shared, Broadcaster: bus,
				Codec: memo.Codec[string, string]{
					Key:    func(k string) string { return k },
					Encode: func(v string) ([]byte, error) { return []byte(v), nil },
					Decode: func(b []byte) (string, error) { return string(b), nil },
				},
			},
			Loader: func(context.Context, []string) (map[string]string, error) {
				return map[string]string{"1": source.Load().(string)}, nil
			},
		})
		check(err)
		return c
	}
	a, b := replica(), replica()
	defer a.Close()
	defer b.Close()
	fmt.Println(a.Get(ctx, "1"))
	fmt.Println(b.Get(ctx, "1"))
	source.Store("Ada")
	check(a.Invalidate(ctx, "1"))
	deadline := time.Now().Add(time.Second)
	for b.Has("1") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	fmt.Println(b.Get(ctx, "1"))
}
```
