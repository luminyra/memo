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
	"unicode/utf8"

	"github.com/luminyra/memo"
	redis "github.com/redis/go-redis/v9"
)

// RemoteConfig configures a [Remote]. Name identifies the cache and is
// required; Prefix, when set, replaces the default "memo:<Name>:" key prefix.
type RemoteConfig struct{ Name, Prefix string }

// Remote is a [memo.Remote] backed by Redis.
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

// Get reads the keys and their remaining TTLs in one transaction. Corrupt
// entries are reported as misses and deleted on a best-effort basis.
func (r *Remote) Get(ctx context.Context, keys []string) (map[string]memo.RemoteEntry, error) {
	out := make(map[string]memo.RemoteEntry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	names := r.names(keys)
	pipe := r.client.TxPipeline()
	batch := pipe.MGet(ctx, names...)
	ttl := make([]*redis.DurationCmd, len(names))
	for i, k := range names {
		ttl[i] = pipe.PTTL(ctx, k)
	}
	_, err := pipe.Exec(ctx)
	values := batch.Val()
	if err != nil {
		return nil, err
	}
	var bad []string
	for i, v := range values {
		if v == nil {
			continue
		}
		s, ok := v.(string)
		if !ok || len(s) == 0 || s[0] != 0 && s != "\x01" {
			bad = append(bad, keys[i])
			continue
		}
		left := ttl[i].Val()
		if left == 0 {
			continue
		}
		out[keys[i]] = memo.RemoteEntry{Key: keys[i], Value: []byte(s[1:]), Missing: s[0] == 1, RemainingTTL: max(0, left)}
	}
	// Removing corrupt entries is best effort: a failure must not turn the
	// valid hits of this batch into misses, and the next read retries it.
	_ = r.Delete(ctx, bad)
	return out, nil
}

// Set stores the entries with ttl, or without expiry when ttl is not positive.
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

// Delete removes the keys.
func (r *Remote) Delete(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	return r.client.Del(ctx, r.names(keys)...).Err()
}

// BroadcasterConfig configures a [Broadcaster]. Name identifies the cache.
type BroadcasterConfig struct{ Name string }

// Broadcaster is a [memo.Broadcaster] over Redis pub/sub.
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

// Publish sends the keys to the other replicas. Keys must be valid UTF-8.
func (b *Broadcaster) Publish(ctx context.Context, keys []string) error {
	for _, k := range keys {
		if !utf8.ValidString(k) {
			return errors.New("memo: invalidation key must be valid UTF-8")
		}
	}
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
	// Read the socket directly. The go-redis channel API silently drops
	// messages when its internal queue stays full.
	reading, stop := context.WithCancel(context.Background())
	go func() {
		for reading.Err() == nil {
			msg, err := sub.Receive(reading)
			if err != nil {
				if reading.Err() != nil {
					return
				}
				reset()
				select {
				case <-reading.Done():
					return
				case <-time.After(100 * time.Millisecond):
				}
				continue
			}
			switch m := msg.(type) {
			case *redis.Subscription:
				reset()
			case *redis.Message:
				var e event
				if json.Unmarshal([]byte(m.Payload), &e) != nil || e.Origin == "" {
					reset()
					continue
				}
				if e.Origin != b.id {
					fn(e.Keys)
				}
			}
		}
	}()
	return sync.OnceValue(func() error { stop(); return sub.Close() }), nil
}
