package memo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/fp"
)

// Loader fetches values for keys missing from the cache. Keys absent from the
// returned map are treated as missing. Loader may reorder or modify its copy
// of the key slice and must be safe for concurrent use.
// It runs in its own goroutine, detached from the callers that wait for it:
// its context ends only after Config.LoadTimeout or when the cache is closed.
type Loader[K comparable, V any] func(ctx context.Context, keys []K) (map[K]V, error)

// call is the in-flight load of one key. Its result fields are written once,
// before done is closed.
type call[V any] struct {
	done    chan struct{}
	waiters int // callers still waiting, protected by the lock of the key's shard
	value   fp.Option[V]
	err     error
	failure *conc.Panic
	// wait is how the load waits for a slot under MaxConcurrentLoads, shared
	// by the calls of one Loader call; nil without a limit.
	wait *slotWait
	// stale is set, under the shard's lock, when the key is written, deleted
	// or purged during the load: the loaded value may predate that change,
	// so it is passed to the waiters but not stored. A stale call is no
	// longer in the in-flight map, so later misses start a fresh load.
	stale        bool
	name         string
	badKey       bool
	remoteExpiry int64
	revoked      bool // distributed invalidation during shared write-back
}

// slotWait lets callers end a load's wait for a slot. A caller inside a
// Loader of the same cache ends it when it starts or joins the load: the slot
// the load waits for may be held by that Loader, which cannot finish before
// the load does.
type slotWait struct {
	ctx  context.Context
	skip context.CancelFunc
}

// loadingKey marks the context a Loader receives with its cache.
type loadingKey struct{}

// invalidate marks the in-flight load of key, if any, as stale, so that its
// result is not stored over a newer write or deletion. It must be called
// with sh.mu held.
func invalidate[K comparable, V any](sh *shard[K, V], key K) {
	if cl := sh.inflight[key]; cl != nil {
		cl.stale = true
		delete(sh.inflight, key)
		sh.forget(key)
	}
}

// isLoading reports whether ctx comes from a Loader of this cache.
func (c *Cache[K, V]) isLoading(ctx context.Context) bool {
	owner, _ := ctx.Value(loadingKey{}).(*Cache[K, V])
	return owner == c
}

// startLoad returns the in-flight load of key and reports whether the caller
// must start it. A new load shares wait, or a new one if wait is nil, and
// startLoad returns the wait it used. A caller from inside a Loader ends the
// load's wait for a slot. It must be called with sh.mu held.
func (c *Cache[K, V]) startLoad(ctx context.Context, sh *shard[K, V], key K, wait *slotWait, name keyName) (*call[V], bool, *slotWait) {
	cl, isNew := sh.inflight[key], false
	if cl == nil {
		isNew = true
		if wait == nil && c.loads != nil {
			wctx, skip := context.WithCancel(c.loading) // also ends on Close
			wait = &slotWait{ctx: wctx, skip: skip}
		}
		cl = &call[V]{done: make(chan struct{}), wait: wait, name: name.value, badKey: name.err != nil}
		if name.err == nil {
			sh.track(key, name.value)
		}
		sh.inflight[key] = cl
	}
	if cl.wait != nil && c.isLoading(ctx) {
		cl.wait.skip()
	}
	return cl, isNew, wait
}

// claimReload starts the background reload of an expired key served by
// GetMany, unless one is running, adding it to the batch in keys and calls
// that shares wait. It returns the wait the batch uses. It must be called
// with sh.mu held.
func (c *Cache[K, V]) claimReload(sh *shard[K, V], key K, wait *slotWait, keys *[]K, calls *[]*call[V], name keyName) *slotWait {
	if cl, isNew, w := c.startLoad(context.Background(), sh, key, wait, name); isNew {
		*keys, *calls = append(*keys, key), append(*calls, cl)
		return w
	}
	return wait
}

// await waits for cl to finish and returns nil, or returns the cause of ctx
// after removing the caller from the waiters of cl. The caller must have
// registered itself as a waiter of cl under the lock of sh.
func await[K comparable, V any](ctx context.Context, sh *shard[K, V], cl *call[V]) error {
	select {
	case <-cl.done:
		return nil
	case <-ctx.Done():
		if leave(sh, cl) {
			return context.Cause(ctx)
		}
		return nil // the load finished first
	}
}

// leave removes a waiter from cl unless the load has already finished, and
// reports whether it did.
func leave[K comparable, V any](sh *shard[K, V], cl *call[V]) bool {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	select {
	case <-cl.done:
		return false
	default:
		cl.waiters--
		return true
	}
}

// load runs detached from any caller's context, so that a canceled Get does
// not fail other callers waiting on the same keys. Every call is finished
// however the Loader ends, so no caller waits forever.
func (c *Cache[K, V]) load(keys []K, calls []*call[V]) {
	if w := calls[0].wait; w != nil {
		defer w.skip() // releases the wait's context
		// Without a slot when a caller from inside a Loader ended the wait.
		if c.loads.TryAcquire(1) || c.loads.Acquire(w.ctx, 1) == nil {
			defer c.loads.Release(1)
		}
	}
	if c.loading.Err() != nil {
		c.finishLoad(keys, calls, nil, context.Cause(c.loading), nil)
		return
	}
	if c.dist.Remote != nil {
		keys, calls = c.readRemote(keys, calls)
		if len(keys) == 0 {
			return
		}
	}
	ctx := c.loading
	if c.cfg.LoadTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.LoadTimeout)
		defer cancel()
	}
	var values map[K]V
	start := time.Now()
	conc.Run(func() error {
		var err error
		// Keep keys aligned with calls even if the loader sorts its input.
		values, err = c.cfg.Loader(ctx, slices.Clone(keys))
		return err
	}, func(err error, p *conc.Panic) {
		c.loadNanos.Add(int64(time.Since(start)))
		if err != nil || p != nil {
			c.loadFailures.Add(1)
		} else {
			c.loadSuccesses.Add(1)
			if c.dist.Remote != nil {
				c.writeRemote(keys, calls, values)
			}
		}
		c.finishLoad(keys, calls, values, err, p)
	})
}

// finishLoad writes the outcome of a Loader call back to the cache, publishes
// it to the waiters and removes the calls from the in-flight maps. A panic
// that no waiter will observe is logged when OnLoadError does not take it: it
// is never raised again on the loading goroutine, which would end the program.
func (c *Cache[K, V]) finishLoad(keys []K, calls []*call[V], values map[K]V, err error, p *conc.Panic) {
	if err != nil && err != ErrClosed {
		err = fmt.Errorf("memo: load: %w", err)
	}
	var costs []int64
	if err == nil && p == nil && c.cfg.Weigher != nil {
		costs, p = c.weighLoaded(keys, values)
	}
	isObserved := false
	for i, key := range keys {
		cl := calls[i]
		v, ok := values[key]
		var cost int64
		if costs != nil {
			cost = costs[i]
		}
		sh := c.shardFor(key)
		sh.mu.Lock()
		if sh.inflight[key] == cl {
			delete(sh.inflight, key)
		}
		switch {
		case p != nil:
			cl.failure = p
		case err != nil:
			cl.err = err
		default:
			switch {
			case cl.stale || cl.badKey:
				// The key changed during the load; keep the newer state.
			case ok || c.cfg.CacheMissing:
				expires := c.expiry(c.cfg.TTL)
				if cl.remoteExpiry != 0 && (expires == 0 || cl.remoteExpiry < expires) {
					expires = cl.remoteExpiry
				}
				sh.store.put(key, v, expires, !ok, cost)
			default:
				sh.store.remove(key)
			}
			cl.value = fp.OptionOf(v, ok)
		}
		sh.forget(key)
		isObserved = isObserved || cl.waiters > 0
		close(cl.done)
		sh.mu.Unlock()
	}
	if c.cfg.OnLoadError != nil {
		reported := err
		if p != nil {
			reported = *p
		}
		if reported != nil {
			if hookErr := conc.Protect(func() error { c.cfg.OnLoadError(keys, reported); return nil }); hookErr != nil {
				slog.Error("memo: OnLoadError panicked", "keys", len(keys), "error", hookErr)
			}
		}
		return
	}
	if p != nil && !isObserved {
		slog.Error("memo: Loader panicked with no caller waiting", "keys", len(keys), "error", *p)
	}
}

// weighLoaded weighs the loaded values that will be stored, on the loading
// goroutine. A Weigher panic is returned as a [conc.Panic] so that the load
// fails for every waiter instead of ending the program.
func (c *Cache[K, V]) weighLoaded(keys []K, values map[K]V) ([]int64, *conc.Panic) {
	costs := make([]int64, len(keys))
	err := conc.Protect(func() error {
		for i, key := range keys {
			if v, ok := values[key]; ok || c.cfg.CacheMissing {
				costs[i] = c.weigh(key, v)
			}
		}
		return nil
	})
	if p, ok := errors.AsType[*conc.Panic](err); ok {
		return nil, p
	}
	return costs, nil
}
