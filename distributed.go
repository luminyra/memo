package memo

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
	// RemainingTTL is zero if unknown or unbounded, negative if expired.
	RemainingTTL time.Duration
}

// Broadcaster delivers other replicas' invalidations and calls reset after
// a gap in delivery. Subscribe returns a function that stops the subscription.
type Broadcaster interface {
	Publish(context.Context, []string) error
	Subscribe(fn func([]string), reset func()) (stop func() error, err error)
}

// guarded confines a failing adapter or codec to the shared tier.
func guarded[T any](fn func() (T, error)) (v T, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("memo: adapter panic: %v", p)
		}
	}()
	return fn()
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
	go func() { v, err := guarded(func() (T, error) { return f(ctx) }); ch <- result{v, err} }()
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
	switch op {
	case "get":
		c.byOp[0].Add(1)
	case "set":
		c.byOp[1].Add(1)
	case "delete":
		c.byOp[2].Add(1)
	case "publish":
		c.byOp[3].Add(1)
	}
	if fn := c.dist.OnError; fn != nil {
		fn(op, keys, err)
	}
	return fmt.Errorf("memo: %s: %w", op, err)
}

func (c *Cache[K, V]) send(ctx context.Context, op string, keys []string, fn func(context.Context, []string) error) error {
	_, err := bounded(ctx, c.dist.Timeout, func(ctx context.Context) (bool, error) { return true, fn(ctx, keys) })
	return c.report(op, keys, err)
}

// Invalidate evicts locally, deletes shared entries and then notifies peers.
// Call after the source transaction commits. Both remote steps are attempted.
// With Remote, a second pass runs in the background by default. Its errors
// go to DistributedConfig.OnError. Set DistributedConfig.InvalidateRedelay below zero to skip it.
func (c *Cache[K, V]) Invalidate(ctx context.Context, keys ...K) error {
	for _, k := range keys {
		c.remove(k, true)
	}
	if len(keys) == 0 || c.dist.Remote == nil && c.dist.Broadcaster == nil {
		return nil
	}
	names := make([]string, 0, len(keys))
	var keyErr error
	for _, k := range keys {
		n := c.keyName(k, "delete")
		if n.err != nil {
			keyErr = n.err
			continue
		}
		names = append(names, n.value)
	}
	if len(names) == 0 {
		return keyErr
	}
	var del, pub error
	if r := c.dist.Remote; r != nil {
		del = c.send(ctx, "delete", names, r.Delete)
		if c.cleanup != nil {
			c.cleanup.add(names, repeat)
		}
		// A reader could have seen the old shared value during Delete.
		for _, k := range keys {
			c.remove(k, true)
		}
	}
	if b := c.dist.Broadcaster; b != nil {
		pub = c.send(ctx, "publish", names, b.Publish)
		if pub == nil {
			c.sent.Add(uint64(len(names)))
		}
	}
	return errors.Join(keyErr, del, pub)
}

// Reverse lookups release mu before taking a shard lock. Writers hold
// the shard lock while maintaining both directions of the index.
type reverseIndex[K comparable] struct {
	mu   sync.Mutex
	keys map[string]K
}
type keyName struct {
	value string
	err   error
}

func (c *Cache[K, V]) keyName(k K, op string) keyName {
	if c.reverse == nil {
		return keyName{}
	}
	n, err := guarded(func() (string, error) { return c.dist.Codec.Key(k), nil })
	return keyName{n, c.report(op, nil, err)}
}

func (sh *shard[K, V]) track(k K, n string) {
	if sh.reverse == nil {
		return
	}
	sh.names[k] = n
	sh.reverse.mu.Lock()
	sh.reverse.keys[n] = k
	sh.reverse.mu.Unlock()
}

func (sh *shard[K, V]) forget(k K) {
	if sh.reverse == nil || sh.inflight[k] != nil {
		return
	}
	if _, ok := sh.store.lookup(k); ok {
		return
	}
	if name, ok := sh.names[k]; ok {
		delete(sh.names, k)
		sh.reverse.mu.Lock()
		delete(sh.reverse.keys, name)
		sh.reverse.mu.Unlock()
	}
}

func (c *Cache[K, V]) evictNames(names []string) {
	for _, n := range names {
		c.reverse.mu.Lock()
		k, ok := c.reverse.keys[n]
		c.reverse.mu.Unlock()
		if ok {
			c.remove(k, true)
		}
	}
}

func (c *Cache[K, V]) receive(names []string) {
	c.evictNames(names)
	if c.cleanup != nil {
		c.cleanup.add(names, compensate)
	}
	c.received.Add(uint64(len(names)))
}

// Publish shared hits independently of the outcome of the remaining Loader call.
func (c *Cache[K, V]) readRemote(keys []K, calls []*call[V]) ([]K, []*call[V]) {
	names := make([]string, 0, len(keys))
	for _, cl := range calls {
		if !cl.badKey {
			names = append(names, cl.name)
		}
	}
	if len(names) == 0 {
		return keys, calls
	}
	start := c.now()
	entries, err := bounded(c.loading, c.dist.Timeout, func(ctx context.Context) (map[string]RemoteEntry, error) { return c.dist.Remote.Get(ctx, names) })
	if err != nil {
		c.report("get", names, err)
		c.remoteMisses.Add(uint64(len(keys)))
		return keys, calls
	}
	var bad []string
	misses, pending := keys[:0], calls[:0]
	hits := make(map[K]V)
	for i, cl := range calls {
		n := cl.name
		k := keys[i]
		e, ok := entries[n]
		ok = ok && !cl.badKey && e.RemainingTTL >= 0
		if ok && e.RemainingTTL > 0 {
			cl.remoteExpiry = start + int64(e.RemainingTTL)
			ok = cl.remoteExpiry > c.now()
		}
		if ok && !e.Missing {
			v, err := guarded(func() (V, error) { return c.dist.Codec.Decode(e.Value) })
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
			cl.remoteExpiry = 0
			misses = append(misses, k)
			pending = append(pending, calls[i])
		}
	}
	c.remoteMisses.Add(uint64(len(misses)))
	if len(bad) > 0 {
		c.send(c.loading, "delete", bad, c.dist.Remote.Delete)
	}
	return misses, pending
}

func (c *Cache[K, V]) writeRemote(keys []K, calls []*call[V], values map[K]V) {
	var entries []RemoteEntry
	var names []string
	var indices []int
	for i, k := range keys {
		v, ok := values[k]
		if calls[i].badKey || !ok && !c.cfg.CacheMissing {
			continue
		}
		e := RemoteEntry{Key: calls[i].name, Missing: !ok}
		if ok {
			data, err := guarded(func() ([]byte, error) { return c.dist.Codec.Encode(v) })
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
	if c.cleanup != nil {
		c.cleanup.add(names, watch)
	}
	c.send(c.loading, "set", names, func(ctx context.Context, _ []string) error {
		return c.dist.Remote.Set(ctx, live, c.dist.RemoteTTL)
	})
	if c.cleanup != nil {
		c.cleanup.add(names, watch)
	}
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
		c.send(c.loading, "delete", stale, c.dist.Remote.Delete)
	}
}

func (c *Cache[K, V]) stale(k K, cl *call[V]) bool {
	sh := c.shardFor(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return cl.stale
}
