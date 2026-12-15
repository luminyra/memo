// Package memotest provides in-memory shared infrastructure for replica tests.
package memotest

import (
	"context"
	"sync"
	"time"

	"github.com/luminyra/memo"
)

type item struct {
	entry   memo.RemoteEntry
	expires time.Time
}

// Remote is an initially empty shared cache.
type Remote struct {
	mu    sync.Mutex
	items map[string]item
}

func (r *Remote) Get(_ context.Context, keys []string) (map[string]memo.RemoteEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]memo.RemoteEntry{}
	for _, k := range keys {
		if i, ok := r.items[k]; ok && (i.expires.IsZero() || time.Now().Before(i.expires)) {
			e := i.entry
			if !i.expires.IsZero() {
				e.RemainingTTL = time.Until(i.expires)
			}
			out[k] = e
		}
	}
	return out, nil
}
func (r *Remote) Set(_ context.Context, entries []memo.RemoteEntry, ttl time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.items == nil {
		r.items = map[string]item{}
	}
	var expiry time.Time
	if ttl != 0 {
		expiry = time.Now().Add(ttl)
	}
	for _, e := range entries {
		r.items[e.Key] = item{e, expiry}
	}
	return nil
}
func (r *Remote) Delete(_ context.Context, keys []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range keys {
		delete(r.items, k)
	}
	return nil
}

// Bus connects distinct Broadcasters. Delivery is synchronous.
type Bus struct {
	mu    sync.Mutex
	peers map[*Broadcaster]func([]string)
}
type Broadcaster struct {
	bus   *Bus
	reset func()
}

func (b *Bus) NewBroadcaster() *Broadcaster { return &Broadcaster{bus: b} }
func (b *Broadcaster) Subscribe(fn func([]string), reset func()) (func() error, error) {
	bus := b.bus
	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.peers == nil {
		bus.peers = map[*Broadcaster]func([]string){}
	}
	bus.peers[b] = fn
	b.reset = reset
	return func() error { bus.mu.Lock(); delete(bus.peers, b); bus.mu.Unlock(); return nil }, nil
}
func (b *Broadcaster) Publish(_ context.Context, keys []string) error {
	b.bus.mu.Lock()
	defer b.bus.mu.Unlock()
	for peer, fn := range b.bus.peers {
		if peer != b {
			fn(keys)
		}
	}
	return nil
}

// Reconnect simulates a gap in delivery.
func (b *Broadcaster) Reconnect() {
	b.bus.mu.Lock()
	defer b.bus.mu.Unlock()
	if b.bus.peers[b] != nil {
		b.reset()
	}
}
