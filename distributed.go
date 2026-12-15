package memo

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Codec converts keys and values to their shared representation.
// Key must be deterministic, unique and fast. All functions must be concurrency safe.
type Codec[K comparable, V any] struct {
	Key    func(K) string
	Encode func(V) ([]byte, error)
	Decode func([]byte) (V, error)
}

// Remote is a shared cache. Get omits unknown keys. Zero TTL means no expiry.
// Implementations should honor cancellation and must not modify input slices.
type Remote interface {
	Get(context.Context, []string) (map[string]RemoteEntry, error)
	Set(context.Context, []RemoteEntry, time.Duration) error
	Delete(context.Context, []string) error
}

// RemoteEntry holds either an encoded value or a negative lookup.
type RemoteEntry struct {
	Key     string
	Value   []byte
	Missing bool
}

// Broadcaster delivers other replicas' invalidations and calls reset after
// a gap in delivery. Subscribe returns a function that stops the subscription.
type Broadcaster interface {
	Publish(context.Context, []string) error
	Subscribe(fn func([]string), reset func()) (stop func() error, err error)
}

// Bound even clients that ignore cancellation. A late result belongs only
// to this invocation, never to a subsequent load.
func bounded[T any](parent context.Context, timeout time.Duration, f func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	type result struct {
		v   T
		err error
	}
	ch := make(chan result, 1)
	go func() { v, err := f(ctx); ch <- result{v, err} }()
	select {
	case r := <-ch:
		return r.v, r.err
	case <-ctx.Done():
		var zero T
		return zero, context.Cause(ctx)
	}
}

func (c *Cache[K, V]) report(op string, keys []string, err error) error {
	if err == nil {
		return nil
	}
	c.remoteErrors.Add(1)
	if fn := c.cfg.OnRemoteError; fn != nil {
		fn(op, keys, err)
	}
	return fmt.Errorf("memo: %s: %w", op, err)
}

func (c *Cache[K, V]) send(ctx context.Context, op string, keys []string, fn func(context.Context, []string) error) error {
	_, err := bounded(ctx, c.cfg.RemoteTimeout, func(ctx context.Context) (bool, error) { return true, fn(ctx, keys) })
	return c.report(op, keys, err)
}

// Invalidate evicts locally, deletes shared entries and then notifies peers.
// Call after the source transaction commits. Both remote steps are attempted.
func (c *Cache[K, V]) Invalidate(ctx context.Context, keys ...K) error {
	for _, k := range keys {
		c.remove(k, true)
	}
	if len(keys) == 0 || c.cfg.Remote == nil && c.cfg.Broadcaster == nil {
		return nil
	}
	names := c.names(keys)
	var del, pub error
	if r := c.cfg.Remote; r != nil {
		del = c.send(ctx, "delete", names, r.Delete)
		// A reader could have seen the old shared value during Delete.
		for _, k := range keys {
			c.remove(k, true)
		}
	}
	if b := c.cfg.Broadcaster; b != nil {
		pub = c.send(ctx, "publish", names, b.Publish)
		if pub == nil {
			c.sent.Add(uint64(len(names)))
		}
	}
	return errors.Join(del, pub)
}

func (c *Cache[K, V]) names(keys []K) []string {
	a := make([]string, len(keys))
	for i, k := range keys {
		a[i] = c.cfg.Codec.Key(k)
	}
	return a
}

func (c *Cache[K, V]) receive(names []string) {
	targets := make(map[string]bool, len(names))
	for _, n := range names {
		targets[n] = true
	}
	// Codec.Key need not be reversible. Scan once per batch under shard locks.
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for k := range sh.inflight {
			if targets[c.cfg.Codec.Key(k)] {
				sh.inflight[k].revoked = true
				invalidate(sh, k)
			}
		}
		for k := range sh.store.index {
			if targets[c.cfg.Codec.Key(k)] {
				sh.store.remove(k)
			}
		}
		sh.mu.Unlock()
	}
	c.received.Add(uint64(len(names)))
}

// Publish shared hits independently of the outcome of the remaining Loader call.
func (c *Cache[K, V]) readRemote(keys []K, calls []*call[V]) ([]K, []*call[V]) {
	names := c.names(keys)
	entries, err := bounded(c.loading, c.cfg.RemoteTimeout, func(ctx context.Context) (map[string]RemoteEntry, error) { return c.cfg.Remote.Get(ctx, names) })
	if err != nil {
		c.report("get", names, err)
		c.remoteMisses.Add(uint64(len(keys)))
		return keys, calls
	}
	var bad []string
	misses, pending := keys[:0], calls[:0]
	hits := make(map[K]V)
	for i, n := range names {
		k := keys[i]
		e, ok := entries[n]
		if ok && !e.Missing {
			v, err := c.cfg.Codec.Decode(e.Value)
			if err != nil {
				c.report("get", []string{n}, err)
				bad = append(bad, n)
				ok = false
			} else {
				hits[k] = v
			}
		}
		if ok && (!e.Missing || c.cfg.CacheMissing) {
			c.remoteHits.Add(1)
			c.finishLoad(keys[i:i+1], calls[i:i+1], hits, nil, nil)
		} else {
			misses = append(misses, k)
			pending = append(pending, calls[i])
		}
	}
	c.remoteMisses.Add(uint64(len(misses)))
	if len(bad) > 0 {
		c.send(c.loading, "delete", bad, c.cfg.Remote.Delete)
	}
	return misses, pending
}

func (c *Cache[K, V]) writeRemote(keys []K, calls []*call[V], values map[K]V) {
	var entries []RemoteEntry
	var names []string
	var indices []int
	for i, k := range keys {
		v, ok := values[k]
		if !ok && !c.cfg.CacheMissing {
			continue
		}
		e := RemoteEntry{Key: c.cfg.Codec.Key(k), Missing: !ok}
		if ok {
			data, err := c.cfg.Codec.Encode(v)
			if err != nil {
				c.report("set", []string{e.Key}, err)
				continue
			}
			e.Value = data
		}
		entries = append(entries, e)
		indices = append(indices, i)
	}
	// Recheck after encoding the whole batch, and compensate if invalidation
	// races a write already on the wire. Never hold a shard lock during I/O.
	live := entries[:0]
	active := indices[:0]
	for j, i := range indices {
		if !c.stale(keys[i], calls[i]) {
			live = append(live, entries[j])
			active = append(active, i)
			names = append(names, entries[j].Key)
		}
	}
	if len(live) == 0 {
		return
	}
	c.send(c.loading, "set", names, func(ctx context.Context, _ []string) error {
		return c.cfg.Remote.Set(ctx, live, c.cfg.RemoteTTL)
	})
	var stale []string
	for j, i := range active {
		sh := c.shardFor(keys[i])
		sh.mu.Lock()
		revoked := calls[i].revoked
		sh.mu.Unlock()
		if revoked {
			stale = append(stale, names[j])
		}
	}
	if len(stale) > 0 {
		c.send(c.loading, "delete", stale, c.cfg.Remote.Delete)
	}
}

func (c *Cache[K, V]) stale(k K, cl *call[V]) bool {
	sh := c.shardFor(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return cl.stale
}
