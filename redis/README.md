# memo/redis

Pass a go-redis UniversalClient for standalone, Sentinel or Cluster. The default key prefix is `memo:<name>:`, followed by `{name}:` and the key. A custom Prefix replaces only the first part. The hash tag keeps MGET and DEL in a single slot, so each cache consumes capacity on one shard. Use separate names to spread independent caches. Writes pipeline SET with PX for positive TTLs. Binary values start with a zero byte and a single byte 1 denotes a missing value.

Pub/Sub uses `memo:invalidate:<name>`. Each sender ignores its own random ID. Publish rejects invalid UTF-8 keys. Direct subscription reads avoid channel overflow. Read errors, malformed notifications and resubscription purge local entries. Reads use MGET and PTTL in one transaction to cap local freshness. Malformed values are deleted individually and treated as misses.

Delivery is asynchronous. Keep finite TTLs to recover from message loss. Close caches before closing their shared client. Run `make check` for unit and Docker integration tests or `make integration` for the server suite.

## Two replicas

Run with a clean local Redis server. The atomic value stands in for a committed database row. With `Remote` in `Config.Distributed`, memo schedules a second delete and broadcast after twice `DistributedConfig.Timeout` (200 ms by default). Set `DistributedConfig.InvalidateRedelay` to a positive duration to change the delay or a negative duration to disable the second pass.

```go
package main

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/luminyra/memo"
	backend "github.com/luminyra/memo/redis"
	"github.com/redis/go-redis/v9"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	defer client.Close()
	shared, err := backend.NewRemote(client, backend.RemoteConfig{Name: "customers"})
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
