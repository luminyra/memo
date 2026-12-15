// Package redis implements memo's shared cache and replica invalidation.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/memo"
	redis "github.com/redis/go-redis/v9"
)

type RemoteConfig struct{ Name, Prefix string }
type Remote struct {
	client redis.UniversalClient
	prefix string
}

// NewRemote uses one hash slot per cache for multi-key reads and deletes.
func NewRemote(client redis.UniversalClient, cfg RemoteConfig) (*Remote, error) {
	if client == nil || cfg.Name == "" || strings.ContainsAny(cfg.Name+cfg.Prefix, "{}") {
		return nil, errors.New("memo/redis: client and cache name required, braces reserved for hash tags")
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "memo:" + cfg.Name + ":"
	}
	return &Remote{client, cfg.Prefix + "{" + cfg.Name + "}:"}, nil
}
func (r *Remote) names(keys []string) []string {
	names := make([]string, len(keys))
	for i, k := range keys {
		names[i] = r.prefix + k
	}
	return names
}

func (r *Remote) Get(ctx context.Context, keys []string) (map[string]memo.RemoteEntry, error) {
	out := make(map[string]memo.RemoteEntry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	values, err := r.client.MGet(ctx, r.names(keys)...).Result()
	if err != nil {
		return nil, err
	}
	for i, v := range values {
		if v == nil {
			continue
		}
		s, ok := v.(string)
		if !ok || len(s) == 0 || s[0] != 0 && s != "\x01" {
			return nil, errors.New("memo/redis: malformed entry")
		}
		out[keys[i]] = memo.RemoteEntry{Key: keys[i], Value: []byte(s[1:]), Missing: s[0] == 1}
	}
	return out, nil
}
func (r *Remote) Set(ctx context.Context, entries []memo.RemoteEntry, ttl time.Duration) error {
	pipe := r.client.Pipeline()
	for _, e := range entries {
		data := []byte{1}
		if !e.Missing {
			data = append([]byte{0}, e.Value...)
		}
		if ttl > 0 {
			pipe.Do(ctx, "SET", r.prefix+e.Key, data, "PX", max(int64(1), ttl.Milliseconds()))
		} else {
			pipe.Set(ctx, r.prefix+e.Key, data, 0)
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}
func (r *Remote) Delete(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	return r.client.Del(ctx, r.names(keys)...).Err()
}

type BroadcasterConfig struct{ Name string }
type Broadcaster struct {
	client      redis.UniversalClient
	channel, id string
}
type event struct {
	Origin string   `json:"o"`
	Keys   []string `json:"k"`
}

// NewBroadcaster assigns one origin ID to a local cache.
func NewBroadcaster(client redis.UniversalClient, cfg BroadcasterConfig) (*Broadcaster, error) {
	if client == nil || cfg.Name == "" {
		return nil, errors.New("memo/redis: client and cache name required")
	}
	return &Broadcaster{client, "memo:invalidate:" + cfg.Name, rand.Text()}, nil
}
func (b *Broadcaster) Publish(ctx context.Context, keys []string) error {
	data, _ := json.Marshal(event{b.id, keys})
	return b.client.Publish(ctx, b.channel, data).Err()
}

// Subscribe waits for the first acknowledgement. Further subscription
// acknowledgements indicate a reconnect and a possible message gap.
func (b *Broadcaster) Subscribe(fn func([]string), reset func()) (func() error, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sub := b.client.Subscribe(ctx, b.channel)
	if _, err := sub.ReceiveTimeout(ctx, 3*time.Second); err != nil {
		sub.Close()
		return nil, err
	}
	ch := sub.ChannelWithSubscriptions()
	go func() {
		for msg := range ch {
			switch m := msg.(type) {
			case *redis.Subscription:
				reset()
			case *redis.Message:
				var e event
				if json.Unmarshal([]byte(m.Payload), &e) == nil && e.Origin != "" && e.Origin != b.id {
					fn(e.Keys)
				}
			}
		}
	}()
	return sync.OnceValue(sub.Close), nil
}
