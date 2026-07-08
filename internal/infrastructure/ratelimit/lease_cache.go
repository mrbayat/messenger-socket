package ratelimit

import (
	"sync"
	"sync/atomic"
	"time"
)

// numShards is the L1 stripe count (power of two so shard selection is a
// mask, not a modulo). 256 stripes keep unrelated keys off each other's
// locks under heavy fan-out — there is NO global mutex on any path.
const numShards = 256

// bucketKey identifies one L1 lease entry. It is a comparable struct used
// DIRECTLY as the shard-map key, so the hot path never builds the
// "rl:{event}:u:{id}" string (that allocation happens only on an L1 miss,
// when we must talk to L2). Constructing a bucketKey copies two string
// headers on the stack — zero heap allocation.
type bucketKey struct {
	event string
	id    string
	isIP  bool
}

// entry holds one key's locally-leased tokens. Both fields are accessed
// with atomics so the hot path (consume) never takes a lock on the entry
// itself — only a shard RLock to FIND it.
type entry struct {
	leased      atomic.Int64 // tokens this instance owns locally and may hand out
	expiryNanos atomic.Int64 // UnixNano at which the lease lapses; unused tokens are then discarded
}

// tryConsume atomically takes `cost` tokens if the lease is live and has
// enough. Lock-free CAS loop; returns false (→ go to L2) when the lease
// has expired or is short. The tiny window where expiry lapses mid-CAS is
// the bounded imprecision the design accepts (see README).
func (e *entry) tryConsume(cost, nowNanos int64) bool {
	if nowNanos >= e.expiryNanos.Load() {
		return false
	}
	for {
		l := e.leased.Load()
		if l < cost {
			return false
		}
		if e.leased.CompareAndSwap(l, l-cost) {
			return true
		}
	}
}

type shard struct {
	mu sync.RWMutex
	m  map[bucketKey]*entry
}

// InMemoryLeaseCache is the per-instance L1: a sharded map of key → leased
// tokens. It bounds memory by (a) a background sweeper that drops expired
// leases and (b) a per-shard cap that evicts on insert when full. Safe for
// concurrent use; the consume path is allocation-free.
type InMemoryLeaseCache struct {
	shards        [numShards]shard
	leaseTTLNanos int64
	maxPerShard   int

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewInMemoryLeaseCache builds the L1 cache. leaseTTL is how long a lease
// stays valid before unused tokens are discarded (keep it short, e.g. 1s,
// so worst-case wasted tokens are tiny). maxKeys caps total entries
// (spread across shards); sweepInterval is how often the idle sweeper
// runs. Call Start to launch the sweeper; the returned cache is usable
// immediately either way.
func NewInMemoryLeaseCache(leaseTTL time.Duration, maxKeys int, sweepInterval time.Duration) *InMemoryLeaseCache {
	if maxKeys < numShards {
		maxKeys = numShards
	}
	c := &InMemoryLeaseCache{
		leaseTTLNanos: leaseTTL.Nanoseconds(),
		maxPerShard:   maxKeys / numShards,
		stop:          make(chan struct{}),
	}
	for i := range c.shards {
		c.shards[i].m = make(map[bucketKey]*entry)
	}
	if sweepInterval > 0 {
		c.startSweeper(sweepInterval)
	}
	return c
}

// shardFor selects a stripe by FNV-1a hashing the key's id+event bytes
// (no allocation — hashing iterates the existing string bytes).
func (c *InMemoryLeaseCache) shardFor(k bucketKey) *shard {
	const (
		offset = 1469598103934665603
		prime  = 1099511628211
	)
	var h uint64 = offset
	for i := 0; i < len(k.id); i++ {
		h ^= uint64(k.id[i])
		h *= prime
	}
	for i := 0; i < len(k.event); i++ {
		h ^= uint64(k.event[i])
		h *= prime
	}
	return &c.shards[h&(numShards-1)]
}

// tryConsume is the HOT PATH: RLock the shard, load the entry, RUnlock,
// then atomic-CAS the tokens. Zero heap allocations. Returns false on a
// miss/expired/short lease, signalling the caller to lease from L2.
func (c *InMemoryLeaseCache) tryConsume(k bucketKey, cost, nowNanos int64) bool {
	sh := c.shardFor(k)
	sh.mu.RLock()
	e := sh.m[k]
	sh.mu.RUnlock()
	if e == nil {
		return false
	}
	return e.tryConsume(cost, nowNanos)
}

// grant records tokens leased from L2 into L1. If the existing lease is
// still live the grant ACCUMULATES (concurrent leases add up); if it has
// lapsed the stale tokens are discarded first (no hoarding across idle).
// The lease expiry is refreshed to now+leaseTTL.
func (c *InMemoryLeaseCache) grant(k bucketKey, tokens, nowNanos int64) {
	if tokens <= 0 {
		return
	}
	sh := c.shardFor(k)
	sh.mu.Lock()
	e := sh.m[k]
	if e == nil {
		if len(sh.m) >= c.maxPerShard {
			c.evictOneLocked(sh, nowNanos)
		}
		e = &entry{}
		sh.m[k] = e
	}
	if nowNanos >= e.expiryNanos.Load() {
		e.leased.Store(tokens) // lapsed → discard old, start fresh
	} else {
		e.leased.Add(tokens) // live → accumulate
	}
	e.expiryNanos.Store(nowNanos + c.leaseTTLNanos)
	sh.mu.Unlock()
}

// evictOneLocked drops one entry to make room (caller holds sh.mu). Prefers
// an already-expired entry; otherwise removes an arbitrary one. O(shard)
// worst case but only on the insert-when-full slow path.
func (c *InMemoryLeaseCache) evictOneLocked(sh *shard, nowNanos int64) {
	for k, e := range sh.m {
		if nowNanos >= e.expiryNanos.Load() {
			delete(sh.m, k)
			return
		}
	}
	for k := range sh.m { // none expired → evict arbitrary (rare)
		delete(sh.m, k)
		return
	}
}

func (c *InMemoryLeaseCache) startSweeper(interval time.Duration) {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-t.C:
				c.sweep()
			}
		}
	}()
}

// sweep drops expired leases from every shard, bounding memory as cold
// keys go idle. Per-shard locking keeps unrelated traffic unblocked.
func (c *InMemoryLeaseCache) sweep() {
	now := time.Now().UnixNano()
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		for k, e := range sh.m {
			if now >= e.expiryNanos.Load() {
				delete(sh.m, k)
			}
		}
		sh.mu.Unlock()
	}
}

// Len reports the total number of live L1 entries (test/observability).
func (c *InMemoryLeaseCache) Len() int {
	n := 0
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.RLock()
		n += len(sh.m)
		sh.mu.RUnlock()
	}
	return n
}

// Stop halts the sweeper. Idempotent.
func (c *InMemoryLeaseCache) Stop() {
	c.stopOnce.Do(func() { close(c.stop) })
	c.wg.Wait()
}
