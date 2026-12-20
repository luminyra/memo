// Package nats implements memo invalidation over Core NATS and shared caching over JetStream KV.
package nats

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	nats "github.com/nats-io/nats.go"
)

// BroadcasterConfig configures a [Broadcaster]. Name identifies the cache;
// Prefix, when set, replaces the default subject prefix.
type BroadcasterConfig struct{ Name, Prefix string }

// Broadcaster is a [memo.Broadcaster] over core NATS subjects.
type Broadcaster struct {
	nc          *nats.Conn
	subject, id string
}
type event struct {
	Origin string   `json:"o"`
	Keys   []string `json:"k"`
}

// NewBroadcaster creates a distinct sender identity for one cache replica.
func NewBroadcaster(nc *nats.Conn, cfg BroadcasterConfig) (*Broadcaster, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = "memo.invalidate"
	}
	subject := cfg.Prefix + "." + cfg.Name
	if nc == nil || strings.HasPrefix(subject, ".") || strings.HasSuffix(subject, ".") || strings.Contains(subject, "..") || strings.ContainsAny(subject, "*> \n\t\r") {
		return nil, errors.New("memo/nats: connection and valid subject required")
	}
	return &Broadcaster{nc, subject, rand.Text()}, nil
}

// Publish splits oversized batches at key boundaries.
func (b *Broadcaster) Publish(ctx context.Context, keys []string) error {
	for _, k := range keys {
		if !utf8.ValidString(k) {
			return errors.New("memo: invalidation key must be valid UTF-8")
		}
	}
	return b.split(ctx, keys, b.nc.MaxPayload())
}
func (b *Broadcaster) split(ctx context.Context, keys []string, limit int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, _ := json.Marshal(event{b.id, keys})
	if int64(len(data)) <= limit {
		return b.nc.Publish(b.subject, data)
	}
	if len(keys) < 2 {
		return nats.ErrMaxPayload
	}
	mid := len(keys) / 2
	if err := b.split(ctx, keys[:mid], limit); err != nil {
		return err
	}
	return b.split(ctx, keys[mid:], limit)
}

// Subscribe uses a separate status listener so the owner's reconnect handler remains intact.
func (b *Broadcaster) Subscribe(fn func([]string), reset func()) (func() error, error) {
	status := b.nc.StatusChanged(nats.CONNECTED)
	sub, err := b.nc.Subscribe(b.subject, func(m *nats.Msg) {
		var e event
		if json.Unmarshal(m.Data, &e) != nil || e.Origin == "" {
			reset()
			return
		}
		if e.Origin != b.id {
			fn(e.Keys)
		}
	})
	if err != nil {
		b.nc.RemoveStatusListener(status)
		return nil, err
	}
	stop := sync.OnceValue(func() error { b.nc.RemoveStatusListener(status); return sub.Unsubscribe() })
	// RetryOnFailedConnect queues the subscription until first connection.
	if b.nc.IsConnected() {
		if err = b.nc.FlushTimeout(2 * time.Second); err != nil {
			stop()
			return nil, err
		}
	}
	go monitor(status, sub.StatusChanged(nats.SubscriptionSlowConsumer), reset)
	return stop, nil
}

func monitor(conn <-chan nats.Status, slow <-chan nats.SubStatus, reset func()) {
	for {
		select {
		case _, ok := <-conn:
			if !ok {
				return
			}
		case _, ok := <-slow:
			if !ok {
				return
			}
		}
		reset()
	}
}
