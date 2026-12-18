package memo

import (
	"container/list"
	"sync"
	"time"
)

type cleanupAction int

const (
	watch      cleanupAction = iota // a recent write, no delete unless a peer invalidates it
	compensate                      // a peer invalidated a recent write
	repeat                          // the caller's second delete, including a second notification
)

type scheduled struct {
	name   string
	at     time.Time
	action cleanupAction
}

// One timer and one worker per participating cache. Coalesce repeated keys.
// The queue is ordered by insertion time because every delay is identical.
type redelays struct {
	sync.Mutex
	delay   time.Duration
	pending map[string]*list.Element
	queue   list.List
	wake    chan struct{}
	closed  bool
}

func newRedelays(delay time.Duration) *redelays {
	return &redelays{delay: delay, pending: make(map[string]*list.Element), wake: make(chan struct{}, 1)}
}

func (r *redelays) add(names []string, action cleanupAction) {
	r.Lock()
	defer r.Unlock()
	if r.closed {
		return
	}
	empty := r.queue.Len() == 0
	at := time.Now().Add(r.delay)
	for _, name := range names {
		e := r.pending[name]
		if action == compensate && e == nil {
			continue
		}
		if e != nil {
			old := e.Value.(scheduled)
			// Do not postpone a pending delete when writes keep arriving.
			if old.action != watch && action != repeat {
				continue
			}
			r.queue.Remove(e)
		}
		r.pending[name] = r.queue.PushBack(scheduled{name, at, action})
	}
	if !empty || r.queue.Len() == 0 {
		return
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *redelays) next() (due, notify []string, wait time.Duration) {
	r.Lock()
	defer r.Unlock()
	for r.queue.Len() > 0 {
		e := r.queue.Front()
		item := e.Value.(scheduled)
		if wait = time.Until(item.at); wait > 0 {
			return
		}
		r.queue.Remove(e)
		delete(r.pending, item.name)
		if item.action != watch {
			due = append(due, item.name)
		}
		if item.action == repeat {
			notify = append(notify, item.name)
		}
	}
	return due, notify, 0
}

func (c *Cache[K, V]) cleanLateWrites() {
	r := c.cleanup
	defer func() { r.Lock(); r.closed = true; clear(r.pending); r.queue.Init(); r.Unlock() }()
	for c.loading.Err() == nil {
		due, notify, wait := r.next()
		if len(due) > 0 {
			c.send(c.loading, "delete", due, c.dist.Remote.Delete)
			c.evictNames(due)
			if b := c.dist.Broadcaster; b != nil && len(notify) > 0 && c.send(c.loading, "publish", notify, b.Publish) == nil {
				c.sent.Add(uint64(len(notify)))
			}
			continue
		}
		var timer <-chan time.Time
		if wait > 0 {
			timer = time.After(wait)
		}
		select {
		case <-timer:
		case <-r.wake:
		case <-c.loading.Done():
			return
		}
	}
}
