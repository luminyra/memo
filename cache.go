package memo

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"iter"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/conc"
	"github.com/luminyra/fp"
)

// Loader fetches values for keys missing from the cache. Keys absent from the
// returned map are treated as missing. Loader must be safe for concurrent use.
// It runs in its own goroutine, detached from the callers that wait for it:
// its context ends only after Config.LoadTimeout or when the cache is closed.
type Loader[K comparable, V any] func(ctx context.Context, keys []K) (map[K]V, error)

// Config configures a Cache. Only Capacity, or MaxCost with a Weigher, is
// required; the zero value of every other field disables the feature it
// controls. The fields directly in Config configure the local cache and its
// Loader; Distributed shares the cache with other processes.
type Config[K comparable, V any] struct {
	// Capacity is the maximum number of entries. It must be positive, except
	// with a MaxCost, where zero means no limit on the number of entries.
	Capacity int

	// MaxCost bounds the total cost of the entries, as Weigher reports it,
	// such as their size in bytes. When a write would exceed it, entries are
	// evicted in Policy order until the new entry fits. An entry costing more
	// than MaxCost, or than its shard's part of it with Shards, is not
	// cached: the write removes any entry for its key, and a load still
	// returns the value to its callers. Zero means no cost bound. It requires
	// a Weigher.
	MaxCost int64

	// Weigher returns the cost of an entry, called on every write and
	// stored load. A key cached as missing is weighed with the zero V. A
	// negative cost counts as zero. Weigher runs outside the shard lock and must be
	// concurrency safe. Without MaxCost, costs are only summed for Cache.Cost.
	// A panic while weighing loaded values fails that load like a Loader
	// panic; a panic in Set reaches its caller.
	Weigher func(key K, value V) int64

	// Policy selects the entry to evict when the cache is full. The zero
	// value is LRU.
	Policy Policy

	// TTL is how long entries stay fresh. Zero means entries never expire.
	TTL time.Duration

	// Jitter shortens each TTL by a random fraction in [0, Jitter), so that
	// entries written together do not expire together. It must be in [0, 1).
	Jitter float64

	// Loader is called by Get and GetMany on a miss.
	Loader Loader[K, V]

	// CacheMissing makes the cache remember keys that Loader did not return,
	// so they are not loaded again until their TTL expires. It requires a
	// Loader.
	CacheMissing bool

	// StaleWhileRevalidate lets Get serve an expired value for up to this
	// long after its TTL while it is reloaded in the background. It requires
	// a Loader and a TTL.
	//
	// Nobody waits for such a background reload, so a panic in the Loader
	// during one goes to OnLoadError, or is logged with [slog] when that is
	// nil, rather than ending the program.
	//
	// GetMany reloads the expired keys it serves with a single Loader call,
	// together with its misses.
	//
	// A failed reload leaves the value expired, so the next Get starts
	// another. While the source of the values is down and fails at once,
	// nearly every Get of an expired key calls the Loader. Wrap the Loader
	// in a circuit breaker, such as github.com/luminyra/resil's Breaker, to
	// spare the source.
	StaleWhileRevalidate time.Duration

	// OnLoadError, when set, is called with the keys and error of every
	// failed load, including background reloads that no caller waits for.
	// A Loader panic is passed to it as a [conc.Panic]. It runs on
	// the loading goroutine after the waiters have been released, and must
	// be safe for concurrent use. A panic in it is logged with [slog].
	OnLoadError func(keys []K, err error)

	// LoadTimeout bounds each Loader call: its context ends after this long,
	// so a Loader that honors its context cannot hold a key's load, or a
	// MaxConcurrentLoads slot, forever. Zero means no limit.
	LoadTimeout time.Duration

	// MaxConcurrentLoads limits how many Loader calls run at once, so a burst
	// of misses cannot overload the data source. Further loads queue in
	// arrival order; their callers keep waiting and may give up through their
	// own contexts. Zero means no limit.
	//
	// A Loader may read other keys from its own cache. When it passes on the
	// context it received, the loads it starts or joins do not wait for the
	// limit, since the slot they would wait for may be its own; nested loads
	// can therefore exceed the limit. A Loader that reads its own cache with
	// an unrelated context, such as context.Background(), can deadlock once
	// the limit is reached.
	MaxConcurrentLoads int

	// Shards splits the cache into this many independently locked parts,
	// chosen by a hash of the key, so that concurrent callers working on
	// different keys rarely wait for each other. Each shard holds
	// Capacity/Shards entries (rounded up) and applies Policy on its own, so
	// eviction order is exact within a shard only. Zero or one means a single
	// shard. Use about as many shards as busy goroutines, such as
	// runtime.GOMAXPROCS(0), when profiling shows contention.
	Shards int

	// Distributed shares the cache with other processes through a Remote
	// second level, a Broadcaster of invalidations, or both. Nil keeps the
	// cache local to the process.
	Distributed *DistributedConfig[K, V]
}

// DistributedConfig configures how a Cache is shared with other processes,
// in [Config.Distributed]. It needs a Remote, a Broadcaster or both, and
// Codec.Key.
type DistributedConfig[K comparable, V any] struct {
	// Codec converts keys and values to their shared representation.
	// Codec.Key is always required; Remote also requires Encode and Decode.
	Codec Codec[K, V]

	// Remote is the shared second level, read on a local miss before the
	// Loader and written with what it loads. It requires Config.Loader.
	Remote Remote

	// RemoteTTL is the lifetime of entries written to Remote. It defaults to
	// Config.TTL and must cover it.
	RemoteTTL time.Duration

	// Broadcaster delivers invalidations between processes, so that
	// [Cache.Invalidate] evicts the keys from their local caches too.
	Broadcaster Broadcaster

	// Timeout bounds each Remote and Broadcaster operation. The default is
	// 100ms.
	Timeout time.Duration

	// InvalidateRedelay schedules a second delete and notification after
	// [Cache.Invalidate] when Remote is set. Zero uses twice Timeout (200ms
	// by default). A positive value sets the delay. A negative value
	// disables the second pass.
	InvalidateRedelay time.Duration

	// OnError reports Remote and Broadcaster failures by operation: "get",
	// "set", "delete" or "publish". It must be safe for concurrent use and
	// return promptly. A panic in it is logged with [slog].
	OnError func(op string, keys []string, err error)
}

func (cfg Config[K, V]) validate() error {
	var errs []error
	if d := cfg.Distributed; d != nil {
		if d.Remote == nil && d.Broadcaster == nil {
			errs = append(errs, errors.New("distributed caching requires Remote or Broadcaster"))
		}
		if d.Codec.Key == nil {
			errs = append(errs, errors.New("distributed caching requires Codec.Key"))
		}
		if d.Remote != nil && (cfg.Loader == nil || d.Codec.Encode == nil || d.Codec.Decode == nil) {
			errs = append(errs, errors.New("remote requires Loader, Codec.Encode and Codec.Decode"))
		}
		if d.Timeout < 0 || d.RemoteTTL < 0 || d.RemoteTTL != 0 && (d.RemoteTTL < cfg.TTL || cfg.TTL == 0) {
			errs = append(errs, errors.New("distributed timeout must be nonnegative and remote TTL must cover local TTL"))
		}
	}
	if !cfg.Policy.isValid() {
		errs = append(errs, fmt.Errorf("unknown policy %d", int(cfg.Policy)))
	}
	if cfg.Capacity < 0 || cfg.Capacity == 0 && cfg.MaxCost <= 0 {
		errs = append(errs, fmt.Errorf("capacity must be positive, got %d", cfg.Capacity))
	}
	if cfg.MaxCost < 0 {
		errs = append(errs, fmt.Errorf("max cost must not be negative, got %d", cfg.MaxCost))
	}
	if cfg.MaxCost > 0 && cfg.Weigher == nil {
		errs = append(errs, errors.New("max cost requires a weigher"))
	}
	if cfg.TTL < 0 {
		errs = append(errs, fmt.Errorf("ttl must not be negative, got %s", cfg.TTL))
	}
	if cfg.Jitter < 0 || cfg.Jitter >= 1 {
		errs = append(errs, fmt.Errorf("jitter must be in [0, 1), got %v", cfg.Jitter))
	}
	if cfg.CacheMissing && cfg.Loader == nil {
		errs = append(errs, errors.New("caching missing keys requires a loader"))
	}
	if cfg.StaleWhileRevalidate < 0 {
		errs = append(errs, fmt.Errorf("stale-while-revalidate must not be negative, got %s", cfg.StaleWhileRevalidate))
	}
	if cfg.MaxConcurrentLoads < 0 {
		errs = append(errs, fmt.Errorf("max concurrent loads must not be negative, got %d", cfg.MaxConcurrentLoads))
	}
	if cfg.MaxConcurrentLoads > 0 && cfg.Loader == nil {
		errs = append(errs, errors.New("max concurrent loads requires a loader"))
	}
	if cfg.Shards < 0 {
		errs = append(errs, fmt.Errorf("shards must not be negative, got %d", cfg.Shards))
	}
	if cfg.LoadTimeout < 0 {
		errs = append(errs, fmt.Errorf("load timeout must not be negative, got %s", cfg.LoadTimeout))
	}
	if cfg.StaleWhileRevalidate > 0 && (cfg.Loader == nil || cfg.TTL == 0) {
		errs = append(errs, errors.New("stale-while-revalidate requires a loader and a ttl"))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("memo: invalid config: %w", err)
	}
	return nil
}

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

// ErrClosed is the cause of the context of Loader calls cancelled by
// [Cache.Close], and the error of loads started after it.
var ErrClosed = errors.New("memo: cache closed")

// Cache is an in-memory cache. Create it with New. A Cache is safe for
// concurrent use, and concurrent loads of the same key are coalesced into one
// Loader call.
type Cache[K comparable, V any] struct {
	cfg    Config[K, V]
	dist   DistributedConfig[K, V] // the zero value for a local cache
	epoch  time.Time               // expiration times are monotonic offsets from epoch
	seed   maphash.Seed
	shards []shard[K, V]
	loads  *conc.Semaphore // nil without Config.MaxConcurrentLoads
	// loading is the context passed to the Loader. It marks calls the
	// Loader makes to this cache, see slotWait, and ends on Close.
	loading context.Context
	close   context.CancelCauseFunc

	// Loader outcomes for Stats; loads span shards, so they are atomic.
	loadSuccesses, loadFailures                            atomic.Uint64
	loadNanos                                              atomic.Int64
	remoteHits, remoteMisses, remoteErrors, sent, received atomic.Uint64
	stop                                                   func() error
	reverse                                                *reverseIndex[K]
	cleanup                                                *redelays
	byOp                                                   [4]atomic.Uint64
}

type shard[K comparable, V any] struct {
	mu       sync.Mutex
	store    store[K, V]
	inflight map[K]*call[V]
	names    map[K]string
	reverse  *reverseIndex[K]
	_        [64]byte // keep the locks of neighboring shards on separate cache lines
}

// New validates cfg and returns an empty cache.
func New[K comparable, V any](cfg Config[K, V]) (*Cache[K, V], error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	var dist DistributedConfig[K, V]
	if cfg.Distributed != nil {
		dist = *cfg.Distributed
		cfg.Distributed = &dist // the caller's struct stays untouched
	}
	if dist.Timeout == 0 {
		dist.Timeout = 100 * time.Millisecond
	}
	if dist.Remote != nil && dist.InvalidateRedelay == 0 {
		if dist.Timeout > math.MaxInt64/2 {
			dist.InvalidateRedelay = math.MaxInt64
		} else {
			dist.InvalidateRedelay = 2 * dist.Timeout
		}
	}
	if dist.RemoteTTL == 0 {
		dist.RemoteTTL = cfg.TTL
	}
	if v, ok := dist.Remote.(interface{ ValidateTTL(time.Duration) error }); ok {
		if err := conc.Protect(func() error { return v.ValidateTTL(dist.RemoteTTL) }); err != nil {
			return nil, err
		}
	}
	n := max(cfg.Shards, 1)
	perShard := (cfg.Capacity + n - 1) / n
	if cfg.Capacity == 0 {
		perShard = math.MaxInt // bounded by MaxCost alone
	}
	costPerShard := cfg.MaxCost/int64(n) + min(cfg.MaxCost%int64(n), 1) // rounded up
	c := &Cache[K, V]{cfg: cfg, dist: dist, epoch: time.Now(), seed: maphash.MakeSeed(), shards: make([]shard[K, V], n)}
	if dist.Remote != nil || dist.Broadcaster != nil {
		c.reverse = &reverseIndex[K]{keys: make(map[string]K)}
	}
	for i := range c.shards {
		c.shards[i].store = newStore[K, V](cfg.Policy, perShard, costPerShard)
		sh := &c.shards[i]
		sh.inflight = make(map[K]*call[V])
		if c.reverse != nil {
			sh.names = make(map[K]string)
			sh.reverse = c.reverse
			sh.store.removed = sh.forget
		}
	}
	if cfg.MaxConcurrentLoads > 0 {
		c.loads = conc.NewSemaphore(int64(cfg.MaxConcurrentLoads))
	}
	base, closeFn := context.WithCancelCause(context.Background())
	c.loading, c.close = context.WithValue(base, loadingKey{}, c), closeFn
	if dist.Remote != nil && dist.InvalidateRedelay > 0 {
		c.cleanup = newRedelays(dist.InvalidateRedelay)
		go c.cleanLateWrites()
	}
	if dist.Broadcaster != nil {
		var stop func() error
		err := conc.Protect(func() (err error) { stop, err = dist.Broadcaster.Subscribe(c.receive, c.Purge); return err })
		if err != nil {
			closeFn(err)
			return nil, fmt.Errorf("memo: subscribe: %w", err)
		}
		c.stop = sync.OnceValue(func() error { return conc.Protect(func() error { return stop() }) })
	}
	return c, nil
}

// Close cancels the context of every running Loader call with the cause
// [ErrClosed], and makes later loads fail with ErrClosed without calling
// the Loader. It does not wait for running Loader calls to return. Stored
// entries can still be read, written and deleted. Close cancels pending
// delayed deletes, stops any subscription once and returns its error.
// The caller owns the underlying connections.
func (c *Cache[K, V]) Close() error {
	c.close(ErrClosed)
	if c.stop != nil {
		return c.stop()
	}
	return nil
}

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

func (c *Cache[K, V]) shardFor(key K) *shard[K, V] {
	if len(c.shards) == 1 {
		return &c.shards[0]
	}
	return &c.shards[maphash.Comparable(c.seed, key)%uint64(len(c.shards))]
}

// now returns the monotonic time since the cache was created. Unlike wall
// clock times, it is unaffected by clock adjustments and fits in 8 bytes.
func (c *Cache[K, V]) now() int64 {
	return int64(time.Since(c.epoch))
}

// Set stores value under key with the configured TTL.
func (c *Cache[K, V]) Set(key K, value V) {
	c.SetWithTTL(key, value, c.cfg.TTL)
}

// SetWithTTL stores value under key with ttl. Zero means the entry never
// expires; jitter still applies to a positive ttl. A negative ttl means the
// value has already expired: it is not stored, and the key is removed.
//
// A write, like a deletion, wins over a load of key that is running: that
// load's result goes to the callers waiting for it but is not stored.
func (c *Cache[K, V]) SetWithTTL(key K, value V, ttl time.Duration) {
	name := c.keyName(key, "set")
	if name.err != nil {
		c.Delete(key)
		return
	}
	cost := c.weigh(key, value)
	expires := c.expiry(ttl)
	sh := c.shardFor(key)
	sh.mu.Lock()
	invalidate(sh, key)
	if ttl < 0 {
		sh.store.remove(key)
	} else {
		if sh.store.put(key, value, expires, false, cost) {
			sh.track(key, name.value)
		}
	}
	sh.mu.Unlock()
}

// Get returns the value for key. On a miss it calls the Loader, if any, and
// caches the result. found is false when the key is absent or cached as
// missing. err is the Loader's error, or [context.Cause] of ctx when ctx ends
// before the load finishes; the load itself keeps running for other callers.
// A cached value is returned even if ctx has ended, but a miss with an ended
// ctx returns its cause without starting a load.
//
// If the Loader panics, Get re-panics with a [conc.Panic] holding the
// original value and stack. If no caller is waiting for the load, the panic
// goes to Config.OnLoadError, or is logged with [slog] when that is nil. A
// Loader that calls [runtime.Goexit]
// fails the load with an error matching [conc.ErrGoexit].
func (c *Cache[K, V]) Get(ctx context.Context, key K) (value V, found bool, err error) {
	var name keyName
	if c.reverse != nil {
		name = c.keyName(key, "get")
	}
	sh := c.shardFor(key)
	sh.mu.Lock()
	if entry, ok, reload := c.lookup(sh, key); ok {
		var cl *call[V]
		if reload {
			cl, reload, _ = c.startLoad(context.Background(), sh, key, nil, name)
		}
		sh.mu.Unlock()
		if reload {
			go c.load([]K{key}, []*call[V]{cl})
		}
		v, found := entry.Get()
		return v, found, nil
	}
	if c.cfg.Loader == nil {
		sh.mu.Unlock()
		return value, false, nil
	}
	if ctx.Err() != nil {
		sh.mu.Unlock()
		return value, false, context.Cause(ctx)
	}
	cl, isNew, _ := c.startLoad(ctx, sh, key, nil, name)
	cl.waiters++
	sh.mu.Unlock()
	if isNew {
		go c.load([]K{key}, []*call[V]{cl})
	}

	if err := await(ctx, sh, cl); err != nil {
		return value, false, err
	}
	if cl.failure != nil {
		panic(*cl.failure)
	}
	v, found := cl.value.Get()
	return v, found, cl.err
}

// GetMany returns the values found for keys. Misses are loaded with a single
// Loader call, so a batch-capable Loader, such as one running a SQL IN
// query, fetches them together. On error GetMany returns the values found so
// far together with the error. Like [Cache.Get], it returns cached values
// even if ctx has ended but starts no load then, and it re-panics with a
// [conc.Panic] if a Loader it waits for panics.
func (c *Cache[K, V]) GetMany(ctx context.Context, keys []K) (map[K]V, error) {
	ended := ctx.Err() != nil // checked once, so a load is never claimed without being started
	result := make(map[K]V, len(keys))
	var (
		misses   []K // keys whose load this call waits for
		calls    []*call[V]
		newKeys  []K // keys whose load this call starts
		newCalls []*call[V]
		wait     *slotWait // shared by the new calls, which load together
		skipped  bool      // a miss was not loaded because ctx had ended
	)
	for _, key := range keys {
		if _, ok := result[key]; ok {
			continue
		}
		var name keyName
		if c.reverse != nil {
			name = c.keyName(key, "get")
		}
		sh := c.shardFor(key)
		sh.mu.Lock()
		if entry, ok, reload := c.lookup(sh, key); ok {
			if reload {
				// Reloaded in the background, in the same Loader call as
				// the misses and other expired keys.
				wait = c.claimReload(sh, key, wait, &newKeys, &newCalls, name)
			}
			sh.mu.Unlock()
			if v, found := entry.Get(); found {
				result[key] = v
			}
			continue
		}
		if c.cfg.Loader == nil || ended {
			sh.mu.Unlock()
			skipped = skipped || c.cfg.Loader != nil
			continue
		}
		cl, isNew, w := c.startLoad(ctx, sh, key, wait, name)
		if isNew {
			wait = w
		}
		cl.waiters++
		sh.mu.Unlock()
		// Index claimed keys in the result map while collecting the batch.
		var pending V
		result[key] = pending
		misses, calls = append(misses, key), append(calls, cl)
		if isNew {
			newKeys, newCalls = append(newKeys, key), append(newCalls, cl)
		}
	}
	// Only completed hits belong in partial results on cancellation or failure.
	for _, key := range misses {
		delete(result, key)
	}
	if len(newKeys) > 0 {
		go c.load(newKeys, newCalls)
	}
	if skipped {
		return result, context.Cause(ctx)
	}

	var errs []error
	for i, key := range misses {
		cl := calls[i]
		err := await(ctx, c.shardFor(key), cl)
		if err != nil || cl.failure != nil {
			for j := i + 1; j < len(misses); j++ {
				leave(c.shardFor(misses[j]), calls[j])
			}
			if err != nil {
				return result, err
			}
			panic(*cl.failure)
		}
		if cl.err != nil {
			errs = append(errs, cl.err)
		} else if v, found := cl.value.Get(); found {
			result[key] = v
		}
	}
	if len(errs) > 1 {
		errs = coll.Uniq(errs)
	}
	return result, errors.Join(errs...)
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

// lookup returns the usable value for key and records the use. An expired
// entry is still usable inside the stale-while-revalidate window; reload
// reports that the caller should then start a reload for it. lookup must be
// called with sh.mu held.
func (c *Cache[K, V]) lookup(sh *shard[K, V], key K) (entry fp.Option[V], ok, reload bool) {
	i, ok := sh.store.lookup(key)
	if !ok {
		sh.store.misses++
		return fp.None[V](), false, false
	}
	n := &sh.store.nodes[i]
	entry = fp.OptionOf(n.value, !n.isMissing)
	if n.expires == 0 { // no TTL: skip reading the clock
		sh.store.touch(i)
		sh.store.hits++
		return entry, true, false
	}
	now := c.now()
	switch {
	case now < n.expires:
		sh.store.touch(i)
		sh.store.hits++
		return entry, true, false
	case c.cfg.StaleWhileRevalidate > 0 && now < n.expires+int64(c.cfg.StaleWhileRevalidate):
		sh.store.touch(i)
		sh.store.hits++
		return entry, true, true
	default:
		sh.store.removeAt(i)
		sh.store.expirations++
		sh.store.misses++
		return fp.None[V](), false, false
	}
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
		values, err = c.cfg.Loader(ctx, keys)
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

// Peek returns the value for key without calling the Loader or updating the
// eviction order. Expired values are not returned.
func (c *Cache[K, V]) Peek(key K) (V, bool) {
	sh := c.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if i, ok := sh.store.lookup(key); ok {
		if n := &sh.store.nodes[i]; !n.isMissing && !c.isExpired(n) {
			return n.value, true
		}
	}
	var zero V
	return zero, false
}

// Has reports whether key holds a fresh value that is not cached as missing.
func (c *Cache[K, V]) Has(key K) bool {
	_, ok := c.Peek(key)
	return ok
}

// All returns an iterator over the fresh entries, in unspecified order.
// Like Peek, it does not update the eviction order, and it skips keys cached
// as missing.
//
// All visits the shards one at a time: when iteration reaches a shard, it
// copies that shard's fresh entries under the shard's lock, releases the
// lock and yields the copies. Each shard is therefore seen as it was at one
// moment, but different shards at different moments, so the entries
// yielded are not a snapshot of the whole cache. A change to a shard that
// has been copied is not seen; a change to one that has not, is. Every key
// is yielded at most once. No lock is held while the loop body runs, so it
// may read and write the cache. Memory use is bounded by the largest shard
// rather than the whole cache. Each range over the iterator starts afresh.
func (c *Cache[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		type entry struct {
			key   K
			value V
		}
		var batch []entry
		defer func() { clear(batch) }() // drop references to yielded values
		for i := range c.shards {
			sh := &c.shards[i]
			clear(batch)
			batch = batch[:0]
			sh.mu.Lock()
			for _, j := range sh.store.index {
				if n := &sh.store.nodes[j]; !n.isMissing && !c.isExpired(n) {
					batch = append(batch, entry{n.key, n.value})
				}
			}
			sh.mu.Unlock()
			for _, e := range batch {
				if !yield(e.key, e.value) {
					return
				}
			}
		}
	}
}

// Delete removes key and reports whether it was present. A load of key that
// is running is not stored when it finishes, as its result may predate the
// deletion; the callers waiting for it still receive it.
func (c *Cache[K, V]) Delete(key K) bool { return c.remove(key, false) }
func (c *Cache[K, V]) remove(key K, distributed bool) bool {
	sh := c.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if cl := sh.inflight[key]; cl != nil {
		cl.revoked = distributed
	}
	invalidate(sh, key)
	return sh.store.remove(key)
}

// Purge removes every entry. Like [Cache.Delete], it keeps the loads that
// are running from storing their results.
func (c *Cache[K, V]) Purge() {
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for _, cl := range sh.inflight {
			cl.stale = true
		}
		clear(sh.inflight)
		sh.store.reset()
		for k := range sh.names {
			sh.forget(k)
		}
		sh.mu.Unlock()
	}
}

// Len returns the number of stored entries, including expired entries not yet
// removed and keys cached as missing.
func (c *Cache[K, V]) Len() int {
	n := 0
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		n += sh.store.len()
		sh.mu.Unlock()
	}
	return n
}

// Cost returns the total cost of the stored entries as Config.Weigher reports
// it, including expired entries not yet removed and keys cached as missing.
// It is zero without a Weigher.
func (c *Cache[K, V]) Cost() int64 {
	var total int64
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		total += sh.store.cost
		sh.mu.Unlock()
	}
	return total
}

// Stats counts what a cache has done since it was created, for metrics such
// as a hit ratio. Every field only grows.
type Stats struct {
	// Hits counts keys that Get and GetMany found stored, including keys
	// cached as missing and expired values served while they are
	// revalidated.
	Hits uint64
	// Misses counts keys that Get and GetMany did not find, or found
	// expired, whether or not a Loader then loaded them.
	Misses uint64
	// LoadSuccesses and LoadFailures count Loader calls by outcome; one
	// call may load several keys. A panic counts as a failure.
	LoadSuccesses, LoadFailures uint64
	// LoadTime is the time spent in Loader calls in total.
	LoadTime time.Duration
	// Evictions counts entries removed to respect Capacity or MaxCost.
	Evictions uint64
	// Expirations counts expired entries that a lookup removed.
	Expirations uint64
	// Distributed hits, misses and invalidations count keys. Errors count failures.
	RemoteHits, RemoteMisses, RemoteErrors, InvalidationsSent, InvalidationsReceived uint64
	RemoteGetErrors, RemoteSetErrors, RemoteDeleteErrors, RemotePublishErrors        uint64
}

// Stats returns the cache's counters. Peek, Has, All, Set, Delete and Purge
// do not change them, and Purge does not reset them. Counting adds no
// allocation and no lock beyond those a lookup already takes.
func (c *Cache[K, V]) Stats() Stats {
	st := Stats{
		RemoteGetErrors: c.byOp[0].Load(), RemoteSetErrors: c.byOp[1].Load(), RemoteDeleteErrors: c.byOp[2].Load(), RemotePublishErrors: c.byOp[3].Load(),
		RemoteHits: c.remoteHits.Load(), RemoteMisses: c.remoteMisses.Load(), RemoteErrors: c.remoteErrors.Load(),
		InvalidationsSent: c.sent.Load(), InvalidationsReceived: c.received.Load(),
		LoadSuccesses: c.loadSuccesses.Load(),
		LoadFailures:  c.loadFailures.Load(),
		LoadTime:      time.Duration(c.loadNanos.Load()),
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		st.Hits += sh.store.hits
		st.Misses += sh.store.misses
		st.Evictions += sh.store.evictions
		st.Expirations += sh.store.expirations
		sh.mu.Unlock()
	}
	return st
}

// weigh returns the cost of an entry, or 0 without a Weigher.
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

func (c *Cache[K, V]) weigh(key K, value V) int64 {
	if c.cfg.Weigher == nil {
		return 0
	}
	return max(c.cfg.Weigher(key, value), 0)
}

func (c *Cache[K, V]) isExpired(n *node[K, V]) bool {
	return n.expires != 0 && c.now() >= n.expires
}

// expiry returns the expiration time for an entry written now with ttl, or 0
// when it never expires.
func (c *Cache[K, V]) expiry(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	if c.cfg.Jitter > 0 {
		ttl -= time.Duration(float64(ttl) * c.cfg.Jitter * rand.Float64())
	}
	now := c.now()
	if int64(ttl) > math.MaxInt64-now {
		return 0 // past the end of time: never expires
	}
	return now + int64(ttl)
}
